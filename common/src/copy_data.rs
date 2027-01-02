//! Low-level data-copy primitive used by the copy path.
//!
//! This replaces `std::fs::copy` so the copy path can keep the destination fd
//! open across the data copy and the subsequent metadata operations (closing
//! the TOCTOU window between writing bytes and setting times/owner/mode).
//!
//! With [`ReflinkMode::Auto`], the copy uses a three-tier fallback chain, fastest first:
//! 1. the in-kernel `copy_file_range` syscall, which is reflink- and
//!    server-side-copy capable (e.g. on Btrfs/XFS/NFSv4.2);
//! 2. when the kernel or filesystem cannot satisfy that, a sparse-aware
//!    userspace copy that walks the source with `SEEK_DATA`/`SEEK_HOLE` and
//!    preserves holes;
//! 3. when the filesystem does not even support `SEEK_DATA`/`SEEK_HOLE` (some
//!    FUSE/older/unusual filesystems return `EINVAL`/`ENOTSUP` for those
//!    `lseek` whences), a plain dense read/write copy loop, which always works
//!    on any regular file (this mirrors what `std::fs::copy` would have done
//!    and exists purely for robustness — it does not preserve holes).
//!
//! [`ReflinkMode::Never`] starts at tier 2, bypassing `copy_file_range` and all
//! of its acceleration. [`SparsePolicy`] controls how the userspace path handles holes:
//! - [`SparsePolicy::Auto`] checks `size >= min_size` (default [`DEFAULT_SPARSE_MIN_SIZE`],
//!   128 KiB) and `st_blocks * 512 < size` before walking `SEEK_DATA`/`SEEK_HOLE`, copying densely
//!   without extent probes when the source is smaller, dense, or those whences are unsupported;
//! - [`SparsePolicy::Always`] skips kernel holes and also scans read chunks in blocks of its
//!   configured [`SparseZeroBlockSize`] (default [`DEFAULT_SPARSE_ZERO_BLOCK_SIZE`], 4 KiB) to
//!   leave all-zero runs unallocated;
//! - [`SparsePolicy::Never`] copies densely without skipping holes.
//!
//! Remote transfers reuse the same `SEEK_DATA`/`SEEK_HOLE` extent discovery, zero-block scanning,
//! and positioned I/O primitives exposed by this module. [`PayloadFile`] applies
//! [`NoCache`] only when issuing userspace reads and writes. It leaves a successful
//! kernel copy alone, even when only a prefix was copied that way.
//!
//! Tiers 2 and 3 are also what a copy between two different filesystems usually
//! takes: current kernels refuse `copy_file_range` across filesystems unless the
//! filesystem implements it itself. Both tiers copy through a buffer of up to
//! 1 MiB that each thread keeps between files (see `KeptBuffer`).
//!
//! # Snapshot-size semantics
//!
//! Callers pass `len`, the size captured when the source was classified. Both
//! the primary and fallback paths copy *up to* `len` and agree on the result:
//! - a source that *grew* after classification is intentionally **not**
//!   over-copied — we copy at most `len` bytes and `dst` ends at `len`;
//! - a source that *shrank* below `len` (e.g. a concurrent truncate — holding
//!   the fd does not prevent it) copies and returns only what the source
//!   provides and sizes `dst` to that actual end, **not** to `len` (no
//!   spurious trailing padding);
//! - a *legitimate* sparse trailing hole (the source's logical size still
//!   equals `len`) keeps `dst` sized to `len`. Whether the trailing region is
//!   left *unallocated* depends on the path: the sparse-aware fallback (tier 2)
//!   preserves the hole, and the primary `copy_file_range` (tier 1) does so only
//!   on reflink/sparse-capable filesystems (e.g. Btrfs/XFS) — on others (e.g.
//!   ext4) the size is still `len` but the region may be fully allocated.
//!
//! These size bounds describe successful copies, not a consistent content snapshot
//! of a source that is modified during the copy. Errors do not roll back writes.
//!
//! # Durability
//!
//! These are synchronous syscalls, so once they return the writes are in the
//! kernel. This function deliberately does **not** `fsync`/`flush` — durability
//! is out of scope here. mtime correctness is the caller's responsibility (it
//! sets times after this returns).
mod cache;

pub use cache::{CacheHint, CacheHints, NoCache, PayloadFile};
use std::fs::File;
use std::os::fd::AsFd;
use std::os::unix::fs::FileExt;

/// Maximum userspace copy buffer size (1 MiB), bounded further by each extent.
const FALLBACK_BUF_SIZE: usize = 1024 * 1024;
/// Default minimum logical file size in bytes eligible for `--sparse=auto` probing (128 KiB).
///
/// Matches ZFS's default `recordsize` so small files on compressed or inline-data filesystems
/// skip `SEEK_DATA`/`SEEK_HOLE` probing entirely.
pub const DEFAULT_SPARSE_MIN_SIZE: u64 = 128 * 1024;
/// Default block size in bytes scanned for all-zero runs under [`SparseMode::Always`] (4 KiB).
pub const DEFAULT_SPARSE_ZERO_BLOCK_SIZE: usize = 4096;
/// Size in bytes of one POSIX `st_blocks` unit.
const STAT_BLOCK_SIZE: u64 = 512;

thread_local! {
    /// The buffer of the userspace read/write path, kept by each thread between the files it copies.
    static KEPT_BUFFER: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

/// A thread's read/write buffer, taken for one copy and given back when that copy ends, however
/// it ends.
///
/// A buffer made anew for every file costs more than its size suggests. It is zero-filled each
/// time, and an allocator that hands large blocks straight back to the kernel, as the one in the
/// static musl builds does, turns every file into a memory mapping, its page faults and an
/// unmapping. Measured on one 20-CPU host between two memory-backed filesystems, that was 2 to 3
/// times the copy time for 64 KiB to 256 KiB files.
///
/// So each thread keeps the buffer it copied with. It never holds more than
/// [`FALLBACK_BUF_SIZE`], and only as much as the largest extent it has copied; the memory goes
/// when the thread does, which for the runtime's blocking threads is after a few idle seconds.
/// [`BufferRetentionLimit`] (`--local-copy-buffer-retention-limit`) lowers what a thread may keep,
/// down to nothing, without changing how much is read or written at a time.
struct KeptBuffer(Vec<u8>);

impl KeptBuffer {
    fn take() -> Self {
        // a thread that is being torn down has nothing to lend: start empty
        Self(
            KEPT_BUFFER
                .try_with(std::cell::Cell::take)
                .unwrap_or_default(),
        )
    }

    /// The first `len` bytes, growing the buffer to exactly that if it is smaller. Ordinary
    /// growth could leave a thread holding almost twice the chunk size.
    fn first(&mut self, len: usize) -> &mut [u8] {
        if self.0.len() < len {
            self.0.reserve_exact(len - self.0.len());
            self.0.resize(len, 0);
        }
        &mut self.0[..len]
    }

    /// Free what the current thread keeps if it is more than `limit` allows.
    fn free_if_larger_than(limit: BufferRetentionLimit) {
        let _ = KEPT_BUFFER.try_with(|kept| {
            let buffer = kept.take();
            if buffer.capacity() <= limit.0 {
                kept.set(buffer);
            }
        });
    }
}

impl Drop for KeptBuffer {
    fn drop(&mut self) {
        let buffer = std::mem::take(&mut self.0);
        // ignore a thread that is being torn down: the buffer is simply freed
        let _ = KEPT_BUFFER.try_with(|kept| kept.set(buffer));
    }
}

/// What the current thread keeps for its next read/write copy: where the allocation is and how
/// large it is.
#[cfg(test)]
pub(crate) fn kept_buffer() -> (*const u8, usize) {
    let buffer = KEPT_BUFFER.take();
    let identity = (buffer.as_ptr(), buffer.capacity());
    KEPT_BUFFER.set(buffer);
    identity
}

/// The largest read/write buffer a thread may keep between the files it copies.
///
/// The default is the whole chunk of the read/write path (1 MiB). A buffer larger than the limit
/// is freed when its copy ends, so zero keeps nothing and every file then gets a fresh buffer.
/// This bounds idle memory only; it does not change how much is read or written at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferRetentionLimit(pub usize);

impl Default for BufferRetentionLimit {
    fn default() -> Self {
        Self(FALLBACK_BUF_SIZE)
    }
}

impl std::str::FromStr for BufferRetentionLimit {
    type Err = String;

    /// A size as written on a command line: "256KiB", "1MiB", or a number of bytes. One that does
    /// not fit this platform's addresses is as good as no limit.
    fn from_str(size: &str) -> Result<Self, Self::Err> {
        let size: bytesize::ByteSize = size.parse()?;
        Ok(Self(usize::try_from(size.as_u64()).unwrap_or(usize::MAX)))
    }
}

impl std::fmt::Display for BufferRetentionLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", bytesize::ByteSize::b(self.0 as u64))
    }
}

/// Whether local file copies may use reflink-capable acceleration.
///
/// A clone-required `always` mode is intentionally deferred until there is a
/// concrete need for its additional guarantees and failure semantics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum ReflinkMode {
    /// Allow filesystem acceleration, falling back to read/write copying.
    #[default]
    Auto,
    /// Use read/write copying without reflink-capable acceleration.
    Never,
}

/// Minimum logical file size in bytes eligible for `--sparse=auto` hole probing.
///
/// Defaults to [`DEFAULT_SPARSE_MIN_SIZE`] (128 KiB). Files smaller than this threshold skip
/// `SEEK_DATA`/`SEEK_HOLE` probing under [`SparseMode::Auto`] and copy densely, avoiding per-file
/// extent-tree syscalls on compressed or inline-data filesystems that report reduced `st_blocks`
/// (e.g. ZFS, F2FS compression, or inline-data filesystems). Zero disables the minimum-size floor
/// so every non-empty file whose `st_blocks * 512 < size` is probed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct SparseMinSize(u64);

impl SparseMinSize {
    /// Construct a minimum-size threshold in bytes (`0` disables the floor).
    #[must_use]
    pub const fn new(bytes: u64) -> Self {
        Self(bytes)
    }

    /// Return the configured minimum-size threshold in bytes.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl Default for SparseMinSize {
    fn default() -> Self {
        Self(DEFAULT_SPARSE_MIN_SIZE)
    }
}

impl std::str::FromStr for SparseMinSize {
    type Err = String;

    /// A non-negative size as written on a command line: `"0"`, `"128KiB"`, `"1MiB"`, or a plain
    /// number of bytes.
    fn from_str(size: &str) -> Result<Self, Self::Err> {
        let parsed: bytesize::ByteSize = size.parse()?;
        Ok(Self(parsed.as_u64()))
    }
}

impl std::fmt::Display for SparseMinSize {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const GIB: u64 = 1024 * 1024 * 1024;
        const MIB: u64 = 1024 * 1024;
        const KIB: u64 = 1024;
        let bytes = self.0;
        if bytes == 0 {
            f.write_str("0")
        } else if bytes.is_multiple_of(GIB) {
            write!(f, "{}GiB", bytes / GIB)
        } else if bytes.is_multiple_of(MIB) {
            write!(f, "{}MiB", bytes / MIB)
        } else if bytes.is_multiple_of(KIB) {
            write!(f, "{}KiB", bytes / KIB)
        } else {
            write!(f, "{bytes}")
        }
    }
}

/// Non-zero block size in bytes scanned for all-zero runs under [`SparseMode::Always`].
///
/// Defaults to [`DEFAULT_SPARSE_ZERO_BLOCK_SIZE`] (4 KiB). Larger blocks reduce scanning work,
/// wire extent-header overhead, and destination write fragmentation at the cost of coarser hole
/// detection; smaller blocks detect smaller zero runs. Each read chunk is scanned in blocks of
/// this size (capped by the chunk length), so an all-zero chunk smaller than the block size is
/// still omitted as a hole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct SparseZeroBlockSize(std::num::NonZeroUsize);

impl SparseZeroBlockSize {
    /// Construct a validated non-zero scan block size, returning `None` for zero.
    #[must_use]
    pub const fn new(bytes: usize) -> Option<Self> {
        match std::num::NonZeroUsize::new(bytes) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Return the configured scan block size in bytes.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }

    /// Parse a command-line byte size against an explicit addressable host maximum.
    fn parse_for_host_max(size: &str, host_max: usize) -> Result<Self, String> {
        let parsed: bytesize::ByteSize = size.parse()?;
        let raw = parsed.as_u64();
        if raw > host_max as u64 {
            return Err(format!(
                "sparse zero block size ({raw} bytes) exceeds this platform's addressable size (max {host_max})"
            ));
        }
        let size = usize::try_from(raw).expect("validated <= host_max <= usize::MAX");
        Self::new(size)
            .ok_or_else(|| "sparse zero block size must be greater than zero".to_string())
    }
}

impl Default for SparseZeroBlockSize {
    fn default() -> Self {
        Self(
            std::num::NonZeroUsize::new(DEFAULT_SPARSE_ZERO_BLOCK_SIZE)
                .expect("DEFAULT_SPARSE_ZERO_BLOCK_SIZE is non-zero"),
        )
    }
}

impl std::str::FromStr for SparseZeroBlockSize {
    type Err = String;

    /// A positive size as written on a command line: `"4KiB"`, `"64KiB"`, `"1MiB"`, or a plain
    /// number of bytes. Rejects zero and sizes exceeding `usize::MAX`.
    fn from_str(size: &str) -> Result<Self, Self::Err> {
        Self::parse_for_host_max(size, usize::MAX)
    }
}

impl std::fmt::Display for SparseZeroBlockSize {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const MIB: usize = 1024 * 1024;
        const KIB: usize = 1024;
        let bytes = self.0.get();
        if bytes.is_multiple_of(MIB) {
            write!(f, "{}MiB", bytes / MIB)
        } else if bytes.is_multiple_of(KIB) {
            write!(f, "{}KiB", bytes / KIB)
        } else {
            write!(f, "{bytes}")
        }
    }
}

/// CLI policy for detecting and preserving sparse file holes.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    serde::Deserialize,
    serde::Serialize,
    clap::ValueEnum,
)]
#[serde(rename_all = "kebab-case")]
pub enum SparseMode {
    /// Preserve holes detected in sparse source files (default).
    #[default]
    Auto,
    /// Preserve source holes and also punch holes for all-zero blocks.
    Always,
    /// Transfer and write files densely without skipping holes.
    Never,
}

impl SparseMode {
    /// Resolve this CLI mode with the configured auto minimum-size threshold and zero-scan block
    /// size.
    #[must_use]
    pub const fn resolve(
        self,
        min_size: SparseMinSize,
        zero_block_size: SparseZeroBlockSize,
    ) -> SparsePolicy {
        match self {
            Self::Auto => SparsePolicy::Auto(min_size),
            Self::Always => SparsePolicy::Always(zero_block_size),
            Self::Never => SparsePolicy::Never,
        }
    }
}

impl std::fmt::Display for SparseMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Always => "always",
            Self::Never => "never",
        })
    }
}

/// Resolved sparse-file handling policy for local userspace and remote copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum SparsePolicy {
    /// Preserve holes detected in sparse source files of at least this logical size (default
    /// [`DEFAULT_SPARSE_MIN_SIZE`], 128 KiB).
    Auto(SparseMinSize),
    /// Preserve source holes and also punch holes for all-zero blocks of this granularity.
    Always(SparseZeroBlockSize),
    /// Transfer and write files densely without skipping holes.
    Never,
}

impl Default for SparsePolicy {
    fn default() -> Self {
        Self::Auto(SparseMinSize::default())
    }
}

/// Returns `true` when `size` meets `min_size` and `st_blocks` indicates the file may contain
/// unallocated holes.
///
/// Uses the POSIX 512-byte block unit (`st_blocks * 512 < size`). Files smaller than `min_size`
/// return `false` so small files on compressed or inline-data filesystems skip `SEEK_DATA`/
/// `SEEK_HOLE` probing entirely. Larger files on filesystems with transparent compression can
/// still report fewer blocks than logical bytes even when dense, so callers that require hole
/// confirmation probe with [`probe_initial_sparse_extent`].
#[must_use]
pub fn is_likely_sparse(size: u64, blocks: u64, min_size: SparseMinSize) -> bool {
    size > 0 && size >= min_size.get() && blocks.saturating_mul(STAT_BLOCK_SIZE) < size
}

/// Next region produced by walking a source file with `SEEK_DATA`/`SEEK_HOLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SparseExtent {
    /// Non-empty data region `[start, end)` bounded by `len`.
    Data(std::ops::Range<u64>),
    /// `SEEK_DATA`/`SEEK_HOLE` is unsupported or could not advance; read `[off, len)` densely.
    DenseRemainder,
    /// No more data exists in `[off, len)` (trailing hole or `off >= len`).
    End,
}

/// Result of an initial `SEEK_DATA`/`SEEK_HOLE` probe over `[0, size)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InitialSparseProbe {
    /// File is dense across `[0, size)` or the filesystem does not support `SEEK_DATA`/`SEEK_HOLE`.
    Dense,
    /// File has at least one hole in `[0, size)`: `None` for an all-hole file, or `Some` for the
    /// first data extent.
    Sparse(Option<std::ops::Range<u64>>),
}

/// Find the next data extent at or after `off` within `[0, len)` using `SEEK_DATA`/`SEEK_HOLE`.
///
/// The file cursor position of `src` after calling this function is unspecified.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if `off` cannot fit in `off_t` or if `lseek` fails with an
/// unexpected error other than unsupported sparse-seek `errno` values (`EINVAL`, `EOPNOTSUPP`,
/// `ENOSYS`, `ESPIPE`, `ENXIO`).
pub fn next_sparse_extent(src: &impl AsFd, off: u64, len: u64) -> std::io::Result<SparseExtent> {
    next_copy_extent(
        &mut |offset, whence| nix::unistd::lseek(src.as_fd(), offset, whence),
        off,
        len,
    )
}

/// Probe `[0, size)` once to distinguish dense or non-sparse-capable files from sparse files.
///
/// Rewinds `src`'s file offset back to `0` before returning [`InitialSparseProbe::Dense`] so
/// callers can safely fall back to sequential `Read` I/O. When returning
/// [`InitialSparseProbe::Sparse`], the file offset is unspecified.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if probing with `SEEK_DATA`/`SEEK_HOLE` or rewinding the file
/// offset back to `0` fails.
pub fn probe_initial_sparse_extent(src: &File, size: u64) -> std::io::Result<InitialSparseProbe> {
    if size == 0 {
        return Ok(InitialSparseProbe::Dense);
    }
    let mut cursor_moved = false;
    let extent = next_copy_extent(
        &mut |offset, whence| {
            let result = nix::unistd::lseek(src.as_fd(), offset, whence);
            if result.is_ok() {
                cursor_moved = true;
            }
            result
        },
        0,
        size,
    )?;
    match extent {
        SparseExtent::End => Ok(InitialSparseProbe::Sparse(None)),
        SparseExtent::Data(range) if range.start == 0 && range.end >= size => {
            if cursor_moved {
                nix::unistd::lseek(src.as_fd(), 0, nix::unistd::Whence::SeekSet)
                    .map_err(std::io::Error::from)?;
            }
            Ok(InitialSparseProbe::Dense)
        }
        SparseExtent::Data(range) => Ok(InitialSparseProbe::Sparse(Some(range))),
        SparseExtent::DenseRemainder => {
            if cursor_moved {
                nix::unistd::lseek(src.as_fd(), 0, nix::unistd::Whence::SeekSet)
                    .map_err(std::io::Error::from)?;
            }
            Ok(InitialSparseProbe::Dense)
        }
    }
}

/// Query the current logical end of `file` via `lseek(SEEK_END)`.
///
/// Leaves `file`'s cursor positioned at the end of the file.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if `lseek(SEEK_END)` fails or yields a negative offset.
pub fn seek_end(file: &impl AsFd) -> std::io::Result<u64> {
    let end = nix::unistd::lseek(file.as_fd(), 0, nix::unistd::Whence::SeekEnd)
        .map_err(std::io::Error::from)?;
    u64::try_from(end).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("negative SEEK_END offset {end}: {err}"),
        )
    })
}

/// Read once at `offset`, retrying `EINTR`.
///
/// # Errors
///
/// Returns any non-`EINTR` [`std::io::Error`] reported by `read_at`.
pub fn read_at_retry(src: &impl FileExt, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    loop {
        match src.read_at(buf, offset) {
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

/// Write all of `data` at `offset`, retrying `EINTR` and handling short writes.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if the computed write offset overflows `u64`, if `write_at`
/// returns `Ok(0)` (`WriteZero`), or if `write_at` fails with a non-`EINTR` error.
pub fn write_all_at(dst: &impl FileExt, offset: u64, data: &[u8]) -> std::io::Result<()> {
    let mut written = 0;
    while written < data.len() {
        let pos = offset.checked_add(written as u64).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "write offset exceeds u64 range",
            )
        })?;
        match dst.write_at(&data[written..], pos) {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(w) => written += w,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// Set the logical size of an open file descriptor via `ftruncate`, retrying `EINTR`.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if `len` cannot fit in `off_t` or if `ftruncate` fails with a
/// non-`EINTR` error.
pub fn set_len_fd(dst: &impl AsFd, len: u64) -> std::io::Result<()> {
    let len = to_off_t(len)?;
    loop {
        match nix::unistd::ftruncate(dst.as_fd(), len) {
            Err(nix::errno::Errno::EINTR) => {}
            result => return result.map_err(std::io::Error::from),
        }
    }
}

/// Returns `true` if every byte in `bytes` is zero.
fn is_all_zero(bytes: &[u8]) -> bool {
    let mut chunks = bytes.chunks_exact(std::mem::size_of::<u128>());
    for chunk in &mut chunks {
        if u128::from_ne_bytes(chunk.try_into().expect("16-byte chunk")) != 0 {
            return false;
        }
    }
    chunks.remainder().iter().all(|&b| b == 0)
}

/// Iterator yielding contiguous non-zero slices from a buffer, skipping all-zero blocks of the
/// configured [`SparseZeroBlockSize`] (and an all-zero trailing partial block).
#[derive(Debug)]
pub struct NonZeroRuns<'a> {
    base_offset: u64,
    data: &'a [u8],
    pos: usize,
    block_size: usize,
}

impl<'a> Iterator for NonZeroRuns<'a> {
    type Item = (u64, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        while self.pos < self.data.len() {
            let block_end = self
                .pos
                .saturating_add(self.block_size)
                .min(self.data.len());
            if is_all_zero(&self.data[self.pos..block_end]) {
                self.pos = block_end;
                continue;
            }
            let run_start = self.pos;
            let mut run_end = block_end;
            let mut next_pos = block_end;
            while run_end < self.data.len() {
                let next_end = run_end.saturating_add(self.block_size).min(self.data.len());
                if is_all_zero(&self.data[run_end..next_end]) {
                    next_pos = next_end;
                    break;
                }
                run_end = next_end;
                next_pos = next_end;
            }
            self.pos = next_pos;
            return Some((
                self.base_offset + run_start as u64,
                &self.data[run_start..run_end],
            ));
        }
        None
    }
}

/// Split `data` positioned at `base_offset` into coalesced non-zero runs, skipping all-zero
/// `block_size` blocks.
#[must_use]
pub fn split_nonzero_runs(
    base_offset: u64,
    data: &[u8],
    block_size: SparseZeroBlockSize,
) -> NonZeroRuns<'_> {
    NonZeroRuns {
        base_offset,
        data,
        pos: 0,
        block_size: block_size.get(),
    }
}

/// Copy up to `len` bytes between held file descriptors with the chosen policy.
///
/// Copies from byte zero in the source to byte zero in the destination, regardless
/// of their current seek positions, and returns the logical number of bytes copied.
/// File cursor positions after copying are unspecified. Errors may leave a partially
/// written destination; writes are not rolled back.
/// The destination must be empty and exclusively owned by this copy operation.
/// `src_blocks` is the source's POSIX 512-byte `st_blocks` count captured from `fstat`, used by
/// [`SparsePolicy::Auto`] to skip `SEEK_DATA`/`SEEK_HOLE` on dense files without an extra syscall.
/// `ReflinkMode::Auto` tries `copy_file_range` first (so reflink acceleration wins when
/// available); `sparse` governs the userspace path used by `ReflinkMode::Never` or whenever
/// `copy_file_range` falls back. See the module docs for size and durability semantics.
///
/// The userspace path copies through a buffer that the calling thread keeps for its next file
/// unless it is larger than `retention` allows.
///
/// # Errors
///
/// Returns an [`std::io::Error`] if `copy_file_range` fails with a non-fallback error, or if
/// seeking, reading `src`, writing `dst`, or finalizing `dst`'s size via `ftruncate` fails.
pub fn copy_file_data(
    src: &(impl FileExt + AsFd),
    dst: &(impl FileExt + AsFd),
    len: u64,
    src_blocks: u64,
    reflink: ReflinkMode,
    sparse: SparsePolicy,
    retention: BufferRetentionLimit,
) -> std::io::Result<u64> {
    let result = match reflink {
        ReflinkMode::Auto => copy_file_range_all(src, dst, len, src_blocks, sparse),
        ReflinkMode::Never => copy_sparse_fallback(src, dst, 0, len, src_blocks, sparse),
    };
    // the one place the limit is applied: every copy ends here, and has given its buffer back by
    // now, whether it succeeded or not
    KeptBuffer::free_if_larger_than(retention);
    result
}

/// Copy up to `len` bytes from `src` to `dst` using the in-kernel
/// `copy_file_range` (reflink/server-side capable), falling back to a
/// userspace copy honoring `sparse` when the kernel/filesystem can't. Both files are
/// already open; copies start at byte `0` of each via explicit offsets, ignoring
/// the descriptors' cursors. Returns the number of bytes copied.
/// The destination must be empty and exclusively owned by this copy operation.
///
/// See the module docs for snapshot-size and durability semantics.
fn copy_file_range_all(
    src: &(impl FileExt + AsFd),
    dst: &(impl FileExt + AsFd),
    len: u64,
    src_blocks: u64,
    sparse: SparsePolicy,
) -> std::io::Result<u64> {
    copy_file_range_all_with(
        src,
        dst,
        len,
        src_blocks,
        sparse,
        |src_offset, dst_offset, remaining| {
            #[cfg(test)]
            crate::testutils::record_copy_file_range_call();
            nix::fcntl::copy_file_range(
                src.as_fd(),
                Some(src_offset),
                dst.as_fd(),
                Some(dst_offset),
                remaining,
            )
        },
    )
}

/// Run positioned kernel-copy attempts from the confirmed prefix. The syscall
/// must report no confirmed progress on error. Counts above the requested length
/// are rejected with `EIO`; rejecting a count does not undo any kernel writes.
/// Mutated offset arguments are discarded; only an accepted byte count advances
/// the prefix used to initialize both offsets on the next attempt.
fn copy_file_range_all_with(
    src: &(impl FileExt + AsFd),
    dst: &(impl FileExt + AsFd),
    len: u64,
    src_blocks: u64,
    sparse: SparsePolicy,
    mut copy_range: impl FnMut(&mut i64, &mut i64, usize) -> nix::Result<usize>,
) -> std::io::Result<u64> {
    let mut copied: u64 = 0;
    while copied < len {
        let remaining = usize::try_from(len - copied).unwrap_or(usize::MAX);
        // explicit offsets make copying independent of the descriptors' cursors.
        // derive both from confirmed progress, including after an interrupted call.
        let mut src_offset =
            i64::try_from(copied).map_err(|_overflow| nix::errno::Errno::EOVERFLOW)?;
        let mut dst_offset = src_offset;
        match copy_range(&mut src_offset, &mut dst_offset, remaining) {
            Ok(0)
            | Err(
                nix::errno::Errno::ENOSYS
                | nix::errno::Errno::EXDEV
                | nix::errno::Errno::EINVAL
                | nix::errno::Errno::EOPNOTSUPP,
            ) => {
                // eof or unsupported kernel copying: finish through the userspace path.
                // it returns the reconciled total size, which can be below `copied`
                // if the source shrank beneath the prefix already written.
                return copy_sparse_fallback(src, dst, copied, len, src_blocks, sparse);
            }
            Err(nix::errno::Errno::EPERM) if copied == 0 => {
                // syscall permission may be denied while positioned I/O is allowed.
                return copy_sparse_fallback(src, dst, 0, len, src_blocks, sparse);
            }
            Ok(n) if n > remaining => return Err(nix::errno::Errno::EIO.into()),
            Ok(n) => copied += n as u64,
            Err(nix::errno::Errno::EINTR) => {}
            Err(errno) => return Err(std::io::Error::from(errno)),
        }
    }
    Ok(copied)
}

/// Classification of a `SEEK_DATA` probe, used to decide whether the
/// sparse fallback can run or must degrade to a dense read/write copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SparseProbe {
    /// `SEEK_DATA` found a data region starting at this offset.
    Data(u64),
    /// `SEEK_DATA` returned `ENXIO`: no data at or after the probe offset, i.e.
    /// the rest of the file up to its logical end is a hole.
    TrailingHole,
    /// The filesystem does not support `SEEK_DATA`/`SEEK_HOLE` (`EINVAL` or
    /// `ENOTSUP`/`EOPNOTSUPP`): the caller must fall back to a dense copy.
    Unsupported,
}

/// Classify the result of an `lseek(.., SEEK_DATA)` probe (the testable seam for
/// the sparse-vs-dense routing decision).
///
/// - `Ok(off)` -> [`SparseProbe::Data`] at `off`;
/// - `ENXIO` -> [`SparseProbe::TrailingHole`] (a legitimate trailing hole, not
///   an error: the file simply has no more data);
/// - `EINVAL` / `EOPNOTSUPP` (== `ENOTSUP` on Linux) -> [`SparseProbe::Unsupported`],
///   meaning the filesystem rejects the `SEEK_DATA`/`SEEK_HOLE` whences and the
///   sparse walk can't run on it;
/// - any other errno (e.g. `EIO`, `EBADF`) is a genuine failure and is
///   propagated — we deliberately do **not** mask real I/O errors as
///   "unsupported".
fn classify_seek_data(result: nix::Result<libc::off_t>) -> std::io::Result<SparseProbe> {
    match result {
        Ok(off) => match u64::try_from(off) {
            Ok(off) => Ok(SparseProbe::Data(off)),
            // negative off_t from an anomalous filesystem must not wrap to u64::MAX and skip data
            Err(_) => Ok(SparseProbe::Unsupported),
        },
        Err(nix::errno::Errno::ENXIO) => Ok(SparseProbe::TrailingHole),
        // note: ENOTSUP == EOPNOTSUPP numerically on Linux, so this arm also
        // covers ENOTSUP.
        Err(nix::errno::Errno::EINVAL | nix::errno::Errno::EOPNOTSUPP) => {
            Ok(SparseProbe::Unsupported)
        }
        Err(errno) => Err(std::io::Error::from(errno)),
    }
}

/// Sparse-aware userspace copy of the range `[start, len)` from `src` to `dst`,
/// with a dense read/write copy as a final fallback.
///
/// Used for `Never` and as the fallback when `copy_file_range` is unsupported. Under
/// [`SparsePolicy::Never`], or under [`SparsePolicy::Auto`] when [`is_likely_sparse`] returns
/// `false`, it copies densely without issuing `SEEK_DATA`/`SEEK_HOLE`. Otherwise it probes the
/// source with `SEEK_DATA`; if the filesystem supports it, it walks the source's data regions
/// with `SEEK_DATA`/`SEEK_HOLE` and copies only the data extents, so holes (e.g. in a sparse VM
/// or Lustre image) are preserved instead of being expanded to fully-allocated zeros. If the
/// filesystem does not support those whences (some FUSE/older/unusual filesystems return
/// `EINVAL`/`ENOTSUP`), it degrades to a plain read/write loop that always works on a regular
/// file (this matches what `std::fs::copy` would have done — see the module docs). A genuine I/O
/// error during the probe (e.g. `EIO`) is propagated rather than masked as "unsupported".
///
/// The final size is reconciled with the source's *actual* end so this path
/// agrees with the primary one on a shrunk source: after the data loop it
/// bounds the final size by `len`, `SEEK_END`, and any earlier EOF observed by a
/// read, then sizes `dst` to that end if needed. An observed read EOF also bounds
/// virtual files whose advertised size exceeds their readable data.
/// A legitimate trailing hole (source logical size still == `len`) leaves
/// `actual_eof == len`, so `dst` ends at `len` with the trailing region
/// unallocated; a source that shrank below `len` (`actual_eof < len`) sizes
/// `dst` to `actual_eof` rather than padding a spurious hole up to `len`.
///
/// Returns the reconciled total logical size, including the already-copied prefix.
/// The result can be below `start` if the source shrank beneath that prefix.
/// The destination must contain only the already-copied prefix `[0, start)`
/// and remain exclusively owned by this copy operation. `start` must not exceed `len`.
fn copy_sparse_fallback(
    src: &(impl FileExt + AsFd),
    dst: &(impl FileExt + AsFd),
    start: u64,
    len: u64,
    src_blocks: u64,
    sparse: SparsePolicy,
) -> std::io::Result<u64> {
    copy_sparse_fallback_with_seek(
        src,
        dst,
        start,
        len,
        src_blocks,
        sparse,
        |offset, whence| nix::unistd::lseek(src.as_fd(), offset, whence),
    )
}

fn copy_sparse_fallback_with_seek(
    src: &(impl FileExt + AsFd),
    dst: &(impl FileExt + AsFd),
    start: u64,
    len: u64,
    src_blocks: u64,
    sparse: SparsePolicy,
    mut seek: impl FnMut(libc::off_t, nix::unistd::Whence) -> nix::Result<libc::off_t>,
) -> std::io::Result<u64> {
    debug_assert!(start <= len);
    if start == len {
        // the destination already contains the prefix; an empty source needs no work.
        return Ok(len);
    }
    let mut off = start;
    let mut written_end = start;
    let mut read_eof = None;
    let mut buf = KeptBuffer::take();
    let walk_sparse = match sparse {
        SparsePolicy::Never => false,
        SparsePolicy::Auto(min_size) => is_likely_sparse(len, src_blocks, min_size),
        SparsePolicy::Always(_) => true,
    };
    while off < len {
        let extent = if walk_sparse {
            match next_copy_extent(&mut seek, off, len)? {
                SparseExtent::Data(extent) => extent,
                SparseExtent::DenseRemainder => off..len,
                SparseExtent::End => break,
            }
        } else {
            off..len
        };
        // allocate only for data, cap small extents, and reuse the buffer across the walk and,
        // through this thread, across files.
        let capacity = usize::try_from((extent.end - extent.start).min(FALLBACK_BUF_SIZE as u64))
            .expect("clamped to FALLBACK_BUF_SIZE");
        let outcome = copy_data_extent(
            src,
            dst,
            extent.start,
            extent.end,
            buf.first(capacity),
            sparse,
        )?;
        if let Some(end) = outcome.written_end {
            written_end = end;
        }
        if outcome.read_end < extent.end {
            // virtual files can advertise extents and a SEEK_END beyond readable data.
            read_eof = Some(outcome.read_end);
            break;
        }
        off = extent.end;
    }
    // keep the post-loop EOF observation: a source can shrink even after the last write.
    let actual_eof = seek(0, nix::unistd::Whence::SeekEnd).map_err(std::io::Error::from)?;
    let actual_eof = u64::try_from(actual_eof).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("negative SEEK_END offset {actual_eof}: {err}"),
        )
    })?;
    let final_size = len.min(actual_eof).min(read_eof.unwrap_or(len));
    if written_end != final_size {
        // extend trailing holes or remove bytes beyond a concurrently shortened source.
        set_len_fd(dst, final_size)?;
    }
    // the same finalizer accounts for the entire walk, including any dense remainder.
    Ok(final_size)
}

/// Find the next extent, degrading to a dense remainder if sparse probes cannot advance.
fn next_copy_extent(
    seek: &mut impl FnMut(libc::off_t, nix::unistd::Whence) -> nix::Result<libc::off_t>,
    off: u64,
    len: u64,
) -> std::io::Result<SparseExtent> {
    if off >= len {
        return Ok(SparseExtent::End);
    }
    let data = match classify_seek_data(seek(to_off_t(off)?, nix::unistd::Whence::SeekData))? {
        SparseProbe::Data(data) => data,
        SparseProbe::TrailingHole => return Ok(SparseExtent::End),
        SparseProbe::Unsupported => return Ok(SparseExtent::DenseRemainder),
    };
    if data < off {
        return Ok(SparseExtent::DenseRemainder);
    }
    if data >= len {
        return Ok(SparseExtent::End);
    }
    let hole = match seek(to_off_t(data)?, nix::unistd::Whence::SeekHole) {
        Ok(hole) => match u64::try_from(hole) {
            Ok(hole) => hole.min(len),
            Err(_) => return Ok(SparseExtent::DenseRemainder),
        },
        Err(nix::errno::Errno::ENXIO) => len,
        Err(nix::errno::Errno::EINVAL | nix::errno::Errno::EOPNOTSUPP) => {
            return Ok(SparseExtent::DenseRemainder);
        }
        Err(errno) => return Err(std::io::Error::from(errno)),
    };
    if hole <= data {
        // concurrent hole punching can invalidate the preceding SEEK_DATA result.
        // copying the remainder densely also bounds progress on anomalous filesystems.
        return Ok(SparseExtent::DenseRemainder);
    }
    Ok(SparseExtent::Data(data..hole))
}

struct ExtentCopyOutcome {
    read_end: u64,
    written_end: Option<u64>,
}

/// Copy an extent with positioned I/O, retrying interruptions and handling short transfers.
/// Returns the read offset reached (below `to` on EOF) and the highest byte written, if any.
fn copy_data_extent(
    src: &impl FileExt,
    dst: &impl FileExt,
    from: u64,
    to: u64,
    buf: &mut [u8],
    sparse: SparsePolicy,
) -> std::io::Result<ExtentCopyOutcome> {
    let mut pos = from;
    let mut written_end = None;
    while pos < to {
        let want = usize::try_from((to - pos).min(buf.len() as u64)).expect("clamped to buf.len()");
        let n = read_at_retry(src, &mut buf[..want], pos)?;
        if n == 0 {
            break;
        }
        match sparse {
            SparsePolicy::Always(block_size) => {
                for (run_offset, run_bytes) in split_nonzero_runs(pos, &buf[..n], block_size) {
                    write_all_at(dst, run_offset, run_bytes)?;
                    written_end = Some(run_offset + run_bytes.len() as u64);
                }
            }
            SparsePolicy::Auto(_) | SparsePolicy::Never => {
                write_all_at(dst, pos, &buf[..n])?;
                written_end = Some(pos + n as u64);
            }
        }
        pos += n as u64;
    }
    Ok(ExtentCopyOutcome {
        read_end: pos,
        written_end,
    })
}

/// Convert a `u64` byte offset/length to the libc `off_t` expected by nix's
/// lseek/ftruncate, mapping overflow to an io error rather than panicking.
fn to_off_t(value: u64) -> std::io::Result<libc::off_t> {
    libc::off_t::try_from(value).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("file offset {value} exceeds off_t range: {err}"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use std::os::unix::fs::MetadataExt;

    fn dense_copy(src: &File, dst: &File, start: u64, len: u64) -> std::io::Result<u64> {
        copy_sparse_fallback_with_seek(
            src,
            dst,
            start,
            len,
            0,
            SparsePolicy::Auto(SparseMinSize::new(0)),
            |offset, whence| match whence {
                nix::unistd::Whence::SeekData | nix::unistd::Whence::SeekHole => {
                    Err(nix::errno::Errno::EOPNOTSUPP)
                }
                _ => nix::unistd::lseek(src.as_fd(), offset, whence),
            },
        )
    }

    fn make_file(dir: &std::path::Path, name: &str) -> File {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(dir.join(name))
            .expect("open temp file")
    }

    fn copies_with_seek_results(
        start: u64,
        probes: &[(nix::unistd::Whence, libc::off_t, nix::Result<libc::off_t>)],
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"0123456789abcdef";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        let mut dst = make_file(tmp.path(), "dst");
        dst.write_all(&contents[..usize::try_from(start).unwrap()])
            .unwrap();
        let mut probes = probes.iter();
        let copied = copy_sparse_fallback_with_seek(
            &src,
            &dst,
            start,
            contents.len() as u64,
            0,
            SparsePolicy::Auto(SparseMinSize::new(0)),
            |offset, whence| {
                if matches!(whence, nix::unistd::Whence::SeekEnd) {
                    return nix::unistd::lseek(src.as_fd(), offset, whence);
                }
                // exhausting the script fails promptly if the walker loops instead of degrading.
                let &(expected_whence, expected_offset, result) = probes.next().unwrap();
                assert_eq!(
                    (whence as i32, offset),
                    (expected_whence as i32, expected_offset)
                );
                result
            },
        )
        .unwrap();
        assert!(probes.next().is_none());
        assert_eq!(copied, contents.len() as u64);
        assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), contents);
    }

    fn copies_with_kernel_results(
        src: &File,
        dst: &File,
        len: u64,
        steps: &[(i64, usize, nix::Result<usize>)],
        mut before_step: impl FnMut(usize),
    ) -> std::io::Result<u64> {
        let src_blocks = src.metadata().unwrap().blocks();
        let mut steps = steps.iter().enumerate();
        let copied = copy_file_range_all_with(
            src,
            dst,
            len,
            src_blocks,
            SparsePolicy::default(),
            |src_offset, dst_offset, remaining| {
                let (step, &(offset, expected_remaining, result)) = steps.next().unwrap();
                assert_eq!(
                    (*src_offset, *dst_offset, remaining),
                    (offset, offset, expected_remaining)
                );
                before_step(step);
                match result {
                    Ok(n) if n <= remaining => {
                        let mut bytes = vec![0; n];
                        src.read_exact_at(&mut bytes, u64::try_from(*src_offset).unwrap())
                            .unwrap();
                        dst.write_all_at(&bytes, u64::try_from(*dst_offset).unwrap())
                            .unwrap();
                        let delta = i64::try_from(n).unwrap();
                        *src_offset += delta;
                        *dst_offset += delta;
                    }
                    _ => {}
                }
                result
            },
        );
        assert!(steps.next().is_none());
        copied
    }

    /// A source file of `len` bytes that are not all the same.
    fn source_of(dir: &std::path::Path, name: &str, len: usize) -> File {
        let mut file = make_file(dir, name);
        let contents: Vec<u8> = (0..len)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect();
        file.write_all(&contents).unwrap();
        file
    }

    /// Copy `len` bytes of `src` through the read/write path into a new file and check them.
    fn read_write_copy(dir: &std::path::Path, src: &File, name: &str, len: usize) {
        read_write_copy_keeping(dir, src, name, len, BufferRetentionLimit::default());
    }

    /// The same, with the largest buffer the thread may keep afterwards.
    fn read_write_copy_keeping(
        dir: &std::path::Path,
        src: &File,
        name: &str,
        len: usize,
        limit: BufferRetentionLimit,
    ) {
        let dst = make_file(dir, name);
        let src_blocks = src.metadata().unwrap().blocks();
        assert_eq!(
            copy_file_data(
                src,
                &dst,
                len as u64,
                src_blocks,
                ReflinkMode::Never,
                SparsePolicy::default(),
                limit
            )
            .unwrap(),
            len as u64
        );
        let mut expected = vec![0; len];
        src.read_exact_at(&mut expected, 0).unwrap();
        assert!(
            std::fs::read(dir.join(name)).unwrap() == expected,
            "{name} differs"
        );
    }

    // what a thread keeps is the subject of these tests, so each runs on a thread of its own
    fn on_a_fresh_thread(body: impl FnOnce() + Send + 'static) {
        std::thread::spawn(body).join().unwrap();
    }

    // a fresh buffer per file is zero-filled, and with an allocator that hands large blocks
    // straight back to the kernel (the static musl builds' one) it costs a memory mapping, its
    // page faults and an unmapping per file: 2 to 3 times the copy time for 64 KiB to 256 KiB files
    #[test]
    fn a_thread_keeps_its_read_write_buffer_between_files() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 64 * 1024);
            assert_eq!(kept_buffer().1, 0, "nothing is kept before the first copy");
            read_write_copy(tmp.path(), &src, "first", 64 * 1024);
            let after_first = kept_buffer();
            assert_eq!(after_first.1, 64 * 1024);
            read_write_copy(tmp.path(), &src, "second", 64 * 1024);
            assert_eq!(
                kept_buffer(),
                after_first,
                "the second file must be copied through the first one's buffer"
            );
        });
    }

    #[test]
    fn the_kept_buffer_grows_to_the_chunk_size_and_no_further() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 3 * FALLBACK_BUF_SIZE);
            // 600 KiB first: growing by doubling from there would overshoot the chunk size
            read_write_copy(tmp.path(), &src, "smaller", 600 * 1024);
            assert_eq!(kept_buffer().1, 600 * 1024);
            read_write_copy(tmp.path(), &src, "larger", 3 * FALLBACK_BUF_SIZE);
            let full = kept_buffer();
            assert_eq!(full.1, FALLBACK_BUF_SIZE);
            read_write_copy(tmp.path(), &src, "again", 3 * FALLBACK_BUF_SIZE);
            read_write_copy(tmp.path(), &src, "small", 1024);
            assert_eq!(kept_buffer(), full, "a full-size buffer is kept as it is");
        });
    }

    #[test]
    fn a_small_file_does_not_make_a_thread_keep_a_whole_chunk() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 1024);
            read_write_copy(tmp.path(), &src, "copy", 1024);
            assert_eq!(kept_buffer().1, 1024);
        });
    }

    #[test]
    fn a_thread_keeps_no_buffer_larger_than_the_limit() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 256 * 1024);
            let limit = BufferRetentionLimit(64 * 1024);
            read_write_copy_keeping(tmp.path(), &src, "within", 16 * 1024, limit);
            assert_eq!(
                kept_buffer().1,
                16 * 1024,
                "a buffer within the limit is kept"
            );
            read_write_copy_keeping(tmp.path(), &src, "at", 64 * 1024, limit);
            assert_eq!(
                kept_buffer().1,
                64 * 1024,
                "a buffer of exactly the limit is kept"
            );
            read_write_copy_keeping(tmp.path(), &src, "beyond", 256 * 1024, limit);
            assert_eq!(
                kept_buffer().1,
                0,
                "a larger buffer is freed when its copy ends"
            );
            read_write_copy_keeping(tmp.path(), &src, "after", 16 * 1024, limit);
            assert_eq!(kept_buffer().1, 16 * 1024);
        });
    }

    #[test]
    fn a_limit_of_zero_keeps_nothing() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 64 * 1024);
            for name in ["first", "second"] {
                read_write_copy_keeping(tmp.path(), &src, name, 64 * 1024, BufferRetentionLimit(0));
                assert_eq!(kept_buffer().1, 0);
            }
            // an empty file needs no buffer at all, whatever the limit
            read_write_copy_keeping(tmp.path(), &src, "empty", 0, BufferRetentionLimit(0));
            assert_eq!(kept_buffer().1, 0);
        });
    }

    #[test]
    fn a_size_from_the_command_line_becomes_the_limit() {
        for (size, limit) in [
            ("0", 0),
            ("4096", 4096),
            ("64KiB", 64 * 1024),
            ("1MiB", FALLBACK_BUF_SIZE),
            ("1.0 MiB", FALLBACK_BUF_SIZE),
            ("16MiB", 16 * FALLBACK_BUF_SIZE),
        ] {
            assert_eq!(size.parse(), Ok(BufferRetentionLimit(limit)), "{size}");
        }
        for not_a_size in ["", "plenty", "-1", "1 mile"] {
            assert!(
                not_a_size.parse::<BufferRetentionLimit>().is_err(),
                "{not_a_size:?}"
            );
        }
    }

    // a command line parser shows the default and reads it back
    #[test]
    fn the_default_limit_reads_back_from_what_it_is_shown_as() {
        let default = BufferRetentionLimit::default();
        assert_eq!(default.to_string().parse(), Ok(default));
    }

    #[test]
    fn the_default_limit_is_the_whole_chunk() {
        assert_eq!(
            BufferRetentionLimit::default(),
            BufferRetentionLimit(FALLBACK_BUF_SIZE)
        );
    }

    // the kernel's own copy needs no buffer, but the limit applies to whatever the thread holds
    #[test]
    fn the_limit_applies_after_a_kernel_copy_as_well() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 64 * 1024);
            read_write_copy(tmp.path(), &src, "kept", 64 * 1024);
            assert_eq!(kept_buffer().1, 64 * 1024);
            let dst = make_file(tmp.path(), "kernel");
            let src_blocks = src.metadata().unwrap().blocks();
            copy_file_data(
                &src,
                &dst,
                64 * 1024,
                src_blocks,
                ReflinkMode::Auto,
                SparsePolicy::default(),
                BufferRetentionLimit(0),
            )
            .unwrap();
            assert_eq!(kept_buffer().1, 0);
        });
    }

    #[test]
    fn a_failed_copy_gives_the_buffer_back_to_its_thread() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 64 * 1024);
            read_write_copy(tmp.path(), &src, "first", 64 * 1024);
            let kept = kept_buffer();
            assert_eq!(kept.1, 64 * 1024);
            // the first extent is copied, then looking for the next one fails
            let dst = make_file(tmp.path(), "failed");
            let error = copy_sparse_fallback_with_seek(
                &src,
                &dst,
                0,
                64 * 1024,
                0,
                SparsePolicy::Auto(SparseMinSize::new(0)),
                |offset, whence| match (whence, offset) {
                    (nix::unistd::Whence::SeekData, 0) => Ok(0),
                    (nix::unistd::Whence::SeekHole, _) => Ok(4096),
                    _ => Err(nix::errno::Errno::EIO),
                },
            )
            .unwrap_err();
            assert_eq!(error.raw_os_error(), Some(libc::EIO));
            assert_eq!(
                std::fs::metadata(tmp.path().join("failed")).unwrap().len(),
                4096
            );
            assert_eq!(kept_buffer(), kept, "the buffer must survive a failed copy");
            read_write_copy(tmp.path(), &src, "next", 64 * 1024);
            assert_eq!(kept_buffer(), kept);
        });
    }

    // a copy that fails has grown the buffer like any other
    #[test]
    fn the_limit_applies_after_a_failed_copy_as_well() {
        on_a_fresh_thread(|| {
            let tmp = tempfile::tempdir().unwrap();
            let src = source_of(tmp.path(), "src", 64 * 1024);
            // a destination that is not open for writing
            drop(make_file(tmp.path(), "read-only"));
            let dst = File::open(tmp.path().join("read-only")).unwrap();
            let src_blocks = src.metadata().unwrap().blocks();
            for (limit, kept) in [
                (BufferRetentionLimit::default(), 64 * 1024),
                (BufferRetentionLimit(0), 0),
            ] {
                let error = copy_file_data(
                    &src,
                    &dst,
                    64 * 1024,
                    src_blocks,
                    ReflinkMode::Never,
                    SparsePolicy::default(),
                    limit,
                )
                .unwrap_err();
                assert_eq!(error.raw_os_error(), Some(libc::EBADF));
                assert_eq!(kept_buffer().1, kept, "{limit:?}");
            }
        });
    }

    #[test]
    fn falls_back_when_kernel_copy_is_denied_before_progress() {
        for interrupted in [false, true] {
            for len in [7, 16, 20] {
                let tmp = tempfile::tempdir().unwrap();
                let contents = b"0123456789abcdef";
                let mut src = make_file(tmp.path(), "src");
                src.write_all(contents).unwrap();
                let dst = make_file(tmp.path(), "dst");
                nix::unistd::lseek(src.as_fd(), 3, nix::unistd::Whence::SeekSet).unwrap();
                nix::unistd::lseek(dst.as_fd(), 11, nix::unistd::Whence::SeekSet).unwrap();
                let mut steps = Vec::new();
                let len_usize = usize::try_from(len).unwrap();
                if interrupted {
                    steps.push((0, len_usize, Err(nix::errno::Errno::EINTR)));
                }
                steps.push((0, len_usize, Err(nix::errno::Errno::EPERM)));
                let copied = copies_with_kernel_results(&src, &dst, len, &steps, |_| {}).unwrap();
                let expected_len = len.min(contents.len() as u64);
                assert_eq!(copied, expected_len);
                assert_eq!(
                    std::fs::read(tmp.path().join("dst")).unwrap(),
                    &contents[..usize::try_from(expected_len).unwrap()]
                );
            }
        }
    }

    #[test]
    fn propagates_permission_errors_after_partial_kernel_copy() {
        for interrupted in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let contents = b"0123456789abcdef";
            let mut src = make_file(tmp.path(), "src");
            src.write_all(contents).unwrap();
            let dst = make_file(tmp.path(), "dst");
            let mut steps = vec![(0, 16, Ok(8))];
            if interrupted {
                steps.push((8, 8, Err(nix::errno::Errno::EINTR)));
            }
            steps.push((8, 8, Err(nix::errno::Errno::EPERM)));
            let error = copies_with_kernel_results(&src, &dst, 16, &steps, |_| {}).unwrap_err();
            assert_eq!(error.raw_os_error(), Some(libc::EPERM));
            assert_eq!(
                std::fs::read(tmp.path().join("dst")).unwrap(),
                &contents[..8]
            );
        }
    }

    #[test]
    fn propagates_fallback_errors_after_initial_kernel_permission_denial() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = make_file(tmp.path(), "src");
        src.write_all(b"0123456789abcdef").unwrap();
        drop(make_file(tmp.path(), "dst"));
        let dst = File::open(tmp.path().join("dst")).unwrap();
        let error = copies_with_kernel_results(
            &src,
            &dst,
            16,
            &[(0, 16, Err(nix::errno::Errno::EPERM))],
            |_| {},
        )
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EBADF));
        assert_eq!(dst.metadata().unwrap().len(), 0);
    }

    #[test]
    fn rejects_kernel_copy_counts_larger_than_remaining() {
        for prefix in [0, 8] {
            let remaining = 16 - prefix;
            for reported in [remaining + 1, usize::MAX] {
                let tmp = tempfile::tempdir().unwrap();
                let contents = b"0123456789abcdef";
                let mut src = make_file(tmp.path(), "src");
                src.write_all(contents).unwrap();
                let dst = make_file(tmp.path(), "dst");
                let mut steps = Vec::new();
                if prefix != 0 {
                    steps.push((0, 16, Ok(prefix)));
                }
                steps.push((i64::try_from(prefix).unwrap(), remaining, Ok(reported)));
                let error = copies_with_kernel_results(&src, &dst, 16, &steps, |_| {}).unwrap_err();
                assert_eq!(error.raw_os_error(), Some(libc::EIO));
                assert_eq!(
                    std::fs::read(tmp.path().join("dst")).unwrap(),
                    &contents[..prefix]
                );
            }
        }
    }

    #[test]
    fn falls_back_from_the_confirmed_prefix_for_each_outcome() {
        for outcome in [
            Ok(0),
            Err(nix::errno::Errno::ENOSYS),
            Err(nix::errno::Errno::EXDEV),
            Err(nix::errno::Errno::EINVAL),
            Err(nix::errno::Errno::EOPNOTSUPP),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let contents = b"0123456789abcdef";
            let mut src = make_file(tmp.path(), "src");
            src.write_all(contents).unwrap();
            let dst = make_file(tmp.path(), "dst");
            let copied = copies_with_kernel_results(
                &src,
                &dst,
                16,
                &[(0, 16, Ok(8)), (8, 8, outcome)],
                |_| {},
            )
            .unwrap();
            assert_eq!(copied, contents.len() as u64);
            assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), contents);
        }
    }

    #[test]
    fn reports_final_size_when_source_shrinks_after_partial_kernel_copy() {
        for final_len in [0, 3, 8, 12] {
            let tmp = tempfile::tempdir().unwrap();
            let contents = b"0123456789abcdef";
            let mut src = make_file(tmp.path(), "src");
            src.write_all(contents).unwrap();
            let dst = make_file(tmp.path(), "dst");
            let copied = copies_with_kernel_results(
                &src,
                &dst,
                16,
                &[(0, 16, Ok(8)), (8, 8, Err(nix::errno::Errno::EXDEV))],
                |step| {
                    if step == 1 {
                        src.set_len(final_len).unwrap();
                    }
                },
            )
            .unwrap();
            assert_eq!(copied, final_len);
            assert_eq!(dst.metadata().unwrap().len(), final_len);
            assert_eq!(
                std::fs::read(tmp.path().join("dst")).unwrap(),
                &contents[..usize::try_from(final_len).unwrap()]
            );
        }
    }

    #[test]
    fn retries_interrupted_kernel_copies_without_restarting_the_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"0123456789abcdef";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        let dst = make_file(tmp.path(), "dst");
        let copied = copies_with_kernel_results(
            &src,
            &dst,
            16,
            &[
                (0, 16, Ok(8)),
                (8, 8, Err(nix::errno::Errno::EINTR)),
                (8, 8, Ok(8)),
            ],
            |_| {},
        )
        .unwrap();
        assert_eq!(copied, contents.len() as u64);
        assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), contents);
    }

    #[test]
    fn counts_the_sparse_prefix_when_later_probes_are_unsupported() {
        use nix::unistd::Whence::{SeekData, SeekHole};
        for errno in [nix::errno::Errno::EINVAL, nix::errno::Errno::EOPNOTSUPP] {
            copies_with_seek_results(
                4,
                &[
                    (SeekData, 4, Ok(4)),
                    (SeekHole, 4, Ok(8)),
                    (SeekData, 8, Err(errno)),
                ],
            );
        }
    }

    #[test]
    fn copies_densely_when_hole_probes_are_unsupported() {
        use nix::unistd::Whence::{SeekData, SeekHole};
        for errno in [nix::errno::Errno::EINVAL, nix::errno::Errno::EOPNOTSUPP] {
            copies_with_seek_results(4, &[(SeekData, 4, Ok(4)), (SeekHole, 4, Err(errno))]);
        }
    }

    #[test]
    fn copies_densely_when_sparse_probes_do_not_advance() {
        use nix::unistd::Whence::{SeekData, SeekHole};
        copies_with_seek_results(4, &[(SeekData, 4, Ok(0))]);
        for hole in [0, 4] {
            copies_with_seek_results(4, &[(SeekData, 4, Ok(4)), (SeekHole, 4, Ok(hole))]);
        }
    }

    #[test]
    fn propagates_io_errors_from_hole_probes() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = make_file(tmp.path(), "src");
        src.write_all(b"data").unwrap();
        let dst = make_file(tmp.path(), "dst");
        let error = copy_sparse_fallback_with_seek(
            &src,
            &dst,
            0,
            4,
            0,
            SparsePolicy::Auto(SparseMinSize::new(0)),
            |_, whence| match whence {
                nix::unistd::Whence::SeekData => Ok(0),
                nix::unistd::Whence::SeekHole => Err(nix::errno::Errno::EIO),
                _ => unreachable!(),
            },
        )
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn retries_interrupted_extent_io_and_completes_short_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"interrupted reads and short writes";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        let dst = make_file(tmp.path(), "dst");
        let src = crate::testutils::InterruptedFile::new(src);
        let dst = crate::testutils::InterruptedFile::new(dst);
        copy_data_extent(
            &src,
            &dst,
            0,
            contents.len() as u64,
            &mut [0; 8],
            SparsePolicy::default(),
        )
        .unwrap();
        assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), contents);
    }

    #[test]
    fn does_not_pad_past_read_eof_when_seek_reports_a_larger_size() {
        for start in [0, 3] {
            for sparse in [false, true] {
                let tmp = tempfile::tempdir().unwrap();
                let contents = b"short";
                let mut src = make_file(tmp.path(), "src");
                src.write_all(contents).unwrap();
                let mut dst = make_file(tmp.path(), "dst");
                dst.write_all(&contents[..usize::try_from(start).unwrap()])
                    .unwrap();
                // model regular virtual files whose advertised extents exceed readable data.
                let copied = copy_sparse_fallback_with_seek(
                    &src,
                    &dst,
                    start,
                    16,
                    0,
                    SparsePolicy::Auto(SparseMinSize::new(0)),
                    |_, whence| match whence {
                        nix::unistd::Whence::SeekData if sparse => {
                            Ok(libc::off_t::try_from(start).unwrap())
                        }
                        nix::unistd::Whence::SeekData => Err(nix::errno::Errno::EOPNOTSUPP),
                        nix::unistd::Whence::SeekHole | nix::unistd::Whence::SeekEnd => Ok(16),
                        _ => unreachable!(),
                    },
                )
                .unwrap();
                assert_eq!(copied, contents.len() as u64);
                assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), contents);
            }
        }
    }

    #[test]
    fn reconciles_a_source_shrunk_after_the_last_extent() {
        for start in [0, 4] {
            let tmp = tempfile::tempdir().unwrap();
            let contents = b"0123456789abcdef";
            let mut src = make_file(tmp.path(), "src");
            src.write_all(contents).unwrap();
            let mut dst = make_file(tmp.path(), "dst");
            dst.write_all(&contents[..usize::try_from(start).unwrap()])
                .unwrap();
            let copied = copy_sparse_fallback_with_seek(
                &src,
                &dst,
                start,
                contents.len() as u64,
                0,
                SparsePolicy::Auto(SparseMinSize::new(0)),
                |offset, whence| match whence {
                    nix::unistd::Whence::SeekData => Ok(libc::off_t::try_from(start).unwrap()),
                    nix::unistd::Whence::SeekHole => {
                        Ok(libc::off_t::try_from(contents.len()).unwrap())
                    }
                    nix::unistd::Whence::SeekEnd => {
                        src.set_len(3).unwrap();
                        nix::unistd::lseek(src.as_fd(), offset, whence)
                    }
                    _ => unreachable!(),
                },
            )
            .unwrap();
            assert_eq!(copied, 3);
            assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), b"012");
        }
    }

    #[test]
    fn copies_bytes_identically() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"the quick brown fox jumps over the lazy dog";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let src_blocks = src.metadata().unwrap().blocks();
        let copied = copy_file_range_all(
            &src,
            &dst,
            contents.len() as u64,
            src_blocks,
            SparsePolicy::default(),
        )
        .unwrap();
        assert_eq!(copied, contents.len() as u64);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got, contents);
    }

    #[test]
    fn copies_without_copy_file_range_when_reflink_is_disabled() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"a non-empty source with an unaligned size";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        for len in [0, 7, contents.len() as u64, contents.len() as u64 + 100] {
            let dst = make_file(tmp.path(), "never");
            let calls_before = crate::testutils::copy_file_range_calls();
            let copied = copy_file_data(
                &src,
                &dst,
                len,
                src_blocks,
                ReflinkMode::Never,
                SparsePolicy::default(),
                BufferRetentionLimit::default(),
            )
            .unwrap();
            let expected_len = len.min(contents.len() as u64);
            assert_eq!(copied, expected_len);
            assert_eq!(
                std::fs::read(tmp.path().join("never")).unwrap(),
                &contents[..usize::try_from(expected_len).unwrap()]
            );
            assert_eq!(crate::testutils::copy_file_range_calls(), calls_before);
        }
        // prove that the counter observes an attempted syscall, even without reflink support.
        let dst = make_file(tmp.path(), "auto");
        let calls_before = crate::testutils::copy_file_range_calls();
        copy_file_data(
            &src,
            &dst,
            contents.len() as u64,
            src_blocks,
            ReflinkMode::Auto,
            SparsePolicy::default(),
            BufferRetentionLimit::default(),
        )
        .unwrap();
        assert!(crate::testutils::copy_file_range_calls() > calls_before);
        assert_eq!(std::fs::read(tmp.path().join("auto")).unwrap(), contents);
    }

    #[test]
    fn copies_from_zero_with_nonzero_source_and_destination_cursors() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"independent source and destination cursors";
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        for (policy, len) in [
            (ReflinkMode::Auto, 7),
            (ReflinkMode::Auto, contents.len() as u64 + 10),
            (ReflinkMode::Never, contents.len() as u64),
        ] {
            let dst = make_file(tmp.path(), "dst");
            nix::unistd::lseek(src.as_fd(), 3, nix::unistd::Whence::SeekSet).unwrap();
            nix::unistd::lseek(dst.as_fd(), 11, nix::unistd::Whence::SeekSet).unwrap();
            let copied = copy_file_data(
                &src,
                &dst,
                len,
                src_blocks,
                policy,
                SparsePolicy::default(),
                BufferRetentionLimit::default(),
            )
            .unwrap();
            let expected_len = len.min(contents.len() as u64);
            assert_eq!(copied, expected_len);
            assert_eq!(
                std::fs::read(tmp.path().join("dst")).unwrap(),
                &contents[..usize::try_from(expected_len).unwrap()]
            );
        }
    }

    #[test]
    fn preserves_sparse_suffix_after_partial_kernel_copy() {
        let tmp = tempfile::tempdir().unwrap();
        // leave whole 2 MiB regions as holes even on huge-page tmpfs.
        let logical = 8 * 1024 * 1024;
        let src = make_file(tmp.path(), "src");
        src.set_len(logical).unwrap();
        src.write_all_at(b"head", 0).unwrap();
        src.write_all_at(b"tail", 4 * 1024 * 1024).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let logical_usize = usize::try_from(logical).unwrap();
        let copied = copies_with_kernel_results(
            &src,
            &dst,
            logical,
            &[
                (0, logical_usize, Ok(4096)),
                (4096, logical_usize - 4096, Err(nix::errno::Errno::EXDEV)),
            ],
            |_| {},
        )
        .unwrap();
        assert_eq!(copied, logical);
        assert_eq!(dst.metadata().unwrap().len(), logical);
        assert_eq!(
            std::fs::read(tmp.path().join("dst")).unwrap(),
            std::fs::read(tmp.path().join("src")).unwrap()
        );
        let src_allocated = src.metadata().unwrap().blocks() * 512;
        let dst_allocated = dst.metadata().unwrap().blocks() * 512;
        assert!(
            src_allocated < logical,
            "source fixture is not sparse: allocated {src_allocated} >= logical {logical}"
        );
        assert!(
            dst_allocated < logical,
            "destination is not sparse: dst={dst_allocated}, src={src_allocated}, logical={logical}"
        );
    }

    #[test]
    fn copies_sparse_contents_and_trailing_hole_with_auto() {
        let tmp = tempfile::tempdir().unwrap();
        let logical = 64 * 1024;
        let src = make_file(tmp.path(), "src");
        src.set_len(logical).unwrap();
        src.write_all_at(b"head", 0).unwrap();
        src.write_all_at(b"middle", logical / 2).unwrap();
        let dst = make_file(tmp.path(), "dst");
        let src_blocks = src.metadata().unwrap().blocks();
        let copied = copy_file_data(
            &src,
            &dst,
            logical,
            src_blocks,
            ReflinkMode::Auto,
            SparsePolicy::default(),
            BufferRetentionLimit::default(),
        )
        .unwrap();
        assert_eq!(copied, logical);
        assert_eq!(dst.metadata().unwrap().len(), logical);
        assert_eq!(
            std::fs::read(tmp.path().join("dst")).unwrap(),
            std::fs::read(tmp.path().join("src")).unwrap()
        );
        // auto may allocate holes on filesystems without sparse copy_file_range support.
    }

    #[test]
    fn copies_large_file_fully() {
        let tmp = tempfile::tempdir().unwrap();
        let len: usize = 8 * 1024 * 1024;
        // varied bytes so a truncated/short copy would be detectable.
        let data: Vec<u8> = (0..len)
            .map(|i| u8::try_from((i.wrapping_mul(31) ^ (i >> 7)) & 0xff).unwrap())
            .collect();
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&data).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let src_blocks = src.metadata().unwrap().blocks();
        let copied =
            copy_file_range_all(&src, &dst, len as u64, src_blocks, SparsePolicy::default())
                .unwrap();
        assert_eq!(copied, len as u64);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got.len(), len);
        assert!(got == data, "destination bytes differ from source");
    }

    #[test]
    fn preserves_holes_when_reflink_is_disabled() {
        let tmp = tempfile::tempdir().unwrap();
        let logical: u64 = 8 * 1024 * 1024;
        let head = b"HEAD-region-bytes";
        let tail = b"TAIL-region-bytes";
        let tail_off = logical - tail.len() as u64;
        let src = make_file(tmp.path(), "src");
        // create a sparse file: size = logical, small data near start and end,
        // big hole in the middle.
        nix::unistd::ftruncate(src.as_fd(), to_off_t(logical).unwrap()).unwrap();
        src.write_at(head, 0).unwrap();
        src.write_at(tail, tail_off).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let src_blocks = src.metadata().unwrap().blocks();
        // never must preserve holes without relying on copy_file_range support.
        let copied = copy_file_data(
            &src,
            &dst,
            logical,
            src_blocks,
            ReflinkMode::Never,
            SparsePolicy::default(),
            BufferRetentionLimit::default(),
        )
        .unwrap();
        assert_eq!(copied, logical);
        // (a) content byte-equal to src across the whole logical range.
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        let expected = std::fs::read(tmp.path().join("src")).unwrap();
        assert_eq!(got.len() as u64, logical);
        assert_eq!(got, expected, "destination content differs from source");
        // spot-check the data regions explicitly.
        assert_eq!(&got[..head.len()], head);
        assert_eq!(&got[usize::try_from(tail_off).unwrap()..], tail);
        // (b) dst size == logical.
        let dst_meta = std::fs::metadata(tmp.path().join("dst")).unwrap();
        assert_eq!(dst_meta.len(), logical);
        // (c) dst is actually sparse: allocated bytes << logical size.
        let src_meta = std::fs::metadata(tmp.path().join("src")).unwrap();
        let dst_allocated = dst_meta.blocks() * 512;
        let src_allocated = src_meta.blocks() * 512;
        eprintln!(
            "sparse blocks: src={} blocks ({} bytes), dst={} blocks ({} bytes), logical={} bytes",
            src_meta.blocks(),
            src_allocated,
            dst_meta.blocks(),
            dst_allocated,
            logical
        );
        assert!(
            dst_allocated < logical,
            "destination is not sparse: allocated {dst_allocated} >= logical {logical}"
        );
        // dst should be roughly as sparse as src (within a generous factor to
        // tolerate filesystem block-allocation differences).
        assert!(
            dst_allocated <= src_allocated * 4 + 4096,
            "destination far less sparse than source: dst={dst_allocated} src={src_allocated}"
        );
    }

    #[test]
    fn terminates_on_short_source() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = b"short source contents";
        let real_len = contents.len() as u64;
        let mut src = make_file(tmp.path(), "src");
        src.write_all(contents).unwrap();
        src.sync_all().unwrap();
        // create the destination so the worker thread can open it for writing.
        let _dst = make_file(tmp.path(), "dst");
        // claim a length larger than the real file: must return promptly having
        // copied exactly the real bytes (the Ok(0)/EOF guard prevents a hang).
        let claimed = real_len + 4096;
        let (tx, rx) = std::sync::mpsc::channel();
        let src_path = tmp.path().join("src");
        let dst_path = tmp.path().join("dst");
        std::thread::spawn(move || {
            let src = std::fs::File::open(&src_path).unwrap();
            let dst = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&dst_path)
                .unwrap();
            let src_blocks = src.metadata().unwrap().blocks();
            let copied =
                copy_file_range_all(&src, &dst, claimed, src_blocks, SparsePolicy::default())
                    .unwrap();
            tx.send(copied).unwrap();
        });
        let copied = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("copy_file_range_all hung on a short source");
        assert_eq!(copied, real_len);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got, contents);
    }

    #[test]
    fn copies_partial_len_on_both_paths() {
        // caller asks for fewer bytes than the source has: both paths must copy
        // exactly `len` bytes, leave dst at `len`, and return `len`.
        let tmp = tempfile::tempdir().unwrap();
        let full: Vec<u8> = (0u32..4096).map(|i| (i % 251) as u8).collect();
        let len: u64 = 1000;
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&full).unwrap();
        src.sync_all().unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        // primary path.
        let dst_cfr = make_file(tmp.path(), "dst_cfr");
        let copied_cfr =
            copy_file_range_all(&src, &dst_cfr, len, src_blocks, SparsePolicy::default()).unwrap();
        assert_eq!(copied_cfr, len);
        let got_cfr = std::fs::read(tmp.path().join("dst_cfr")).unwrap();
        let len_usize = usize::try_from(len).unwrap();
        assert_eq!(got_cfr.len() as u64, len);
        assert_eq!(got_cfr, &full[..len_usize]);
        // fallback path called directly.
        let dst_fb = make_file(tmp.path(), "dst_fb");
        let copied_fb =
            copy_sparse_fallback(&src, &dst_fb, 0, len, src_blocks, SparsePolicy::default())
                .unwrap();
        assert_eq!(copied_fb, len);
        let got_fb = std::fs::read(tmp.path().join("dst_fb")).unwrap();
        assert_eq!(got_fb.len() as u64, len);
        assert_eq!(got_fb, &full[..len_usize]);
    }

    #[test]
    fn fallback_shrunk_source_not_padded() {
        // locks the primary/fallback reconciliation: when `len` exceeds the
        // source size, the fallback must size dst to the actual source end (not
        // pad a spurious trailing hole up to `len`) and return the actual bytes.
        let tmp = tempfile::tempdir().unwrap();
        let contents: Vec<u8> = (0u32..3000).map(|i| (i % 240) as u8).collect();
        let s = contents.len() as u64;
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&contents).unwrap();
        src.sync_all().unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        let dst = make_file(tmp.path(), "dst");
        let copied = copy_sparse_fallback(
            &src,
            &dst,
            0,
            s + 8192,
            src_blocks,
            SparsePolicy::Auto(SparseMinSize::new(0)),
        )
        .unwrap();
        assert_eq!(
            copied, s,
            "must return actual source bytes, not the claimed len"
        );
        let dst_meta = std::fs::metadata(tmp.path().join("dst")).unwrap();
        assert_eq!(
            dst_meta.len(),
            s,
            "dst must be sized to the source, not padded"
        );
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got, contents);
    }

    #[test]
    fn copies_zero_length() {
        let tmp = tempfile::tempdir().unwrap();
        let mut src = make_file(tmp.path(), "src");
        src.write_all(b"non-empty source contents").unwrap();
        src.sync_all().unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        let dst = make_file(tmp.path(), "dst");
        let calls_before = crate::testutils::copy_file_range_calls();
        let copied =
            copy_file_range_all(&src, &dst, 0, src_blocks, SparsePolicy::default()).unwrap();
        assert_eq!(copied, 0);
        assert_eq!(crate::testutils::copy_file_range_calls(), calls_before);
        let dst_meta = std::fs::metadata(tmp.path().join("dst")).unwrap();
        assert_eq!(dst_meta.len(), 0, "zero-length copy must leave dst empty");
    }

    #[test]
    fn copies_all_hole_source_when_reflink_is_disabled() {
        // a pure-hole source: SEEK_DATA returns ENXIO immediately, so the loop
        // does no copies and only ftruncate sizes dst. dst must be all zeros,
        // sized to `len`, and sparse.
        let tmp = tempfile::tempdir().unwrap();
        let logical: u64 = 4 * 1024 * 1024;
        let src = make_file(tmp.path(), "src");
        nix::unistd::ftruncate(src.as_fd(), to_off_t(logical).unwrap()).unwrap();
        src.sync_all().unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        let dst = make_file(tmp.path(), "dst");
        let copied = copy_file_data(
            &src,
            &dst,
            logical,
            src_blocks,
            ReflinkMode::Never,
            SparsePolicy::default(),
            BufferRetentionLimit::default(),
        )
        .unwrap();
        assert_eq!(copied, logical);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got.len() as u64, logical);
        assert!(
            got.iter().all(|&b| b == 0),
            "all-hole copy must be all zeros"
        );
        let dst_meta = std::fs::metadata(tmp.path().join("dst")).unwrap();
        assert_eq!(dst_meta.len(), logical);
        let dst_allocated = dst_meta.blocks() * 512;
        eprintln!(
            "all-hole: dst={} blocks ({dst_allocated} bytes), logical={logical}",
            dst_meta.blocks()
        );
        assert!(
            dst_allocated < logical,
            "all-hole destination is not sparse: allocated {dst_allocated} >= logical {logical}"
        );
    }

    #[test]
    fn classify_seek_data_routes_by_errno() {
        // the testable seam for the sparse-vs-dense decision. data offset and a
        // legitimate trailing hole stay on the sparse path; the "unsupported"
        // errnos route to dense; a genuine I/O error propagates.
        assert_eq!(
            classify_seek_data(Ok(4096)).unwrap(),
            SparseProbe::Data(4096)
        );
        assert_eq!(
            classify_seek_data(Err(nix::errno::Errno::ENXIO)).unwrap(),
            SparseProbe::TrailingHole
        );
        // EINVAL and EOPNOTSUPP (== ENOTSUP on Linux) mean "fs can't SEEK_DATA".
        assert_eq!(
            classify_seek_data(Err(nix::errno::Errno::EINVAL)).unwrap(),
            SparseProbe::Unsupported
        );
        assert_eq!(
            classify_seek_data(Err(nix::errno::Errno::EOPNOTSUPP)).unwrap(),
            SparseProbe::Unsupported
        );
        assert_eq!(
            classify_seek_data(Err(nix::errno::Errno::ENOTSUP)).unwrap(),
            SparseProbe::Unsupported
        );
        // a genuine I/O error is NOT masked as "unsupported" — it propagates.
        let err = classify_seek_data(Err(nix::errno::Errno::EIO)).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn dense_copy_is_byte_exact_with_embedded_zeros() {
        // dense_copy must reproduce the source byte-for-byte, including embedded
        // zero regions (it does not preserve them as holes, just copies zeros).
        let tmp = tempfile::tempdir().unwrap();
        let len: usize = 3 * FALLBACK_BUF_SIZE + 777; // multiple buffers + a tail.
        let mut data: Vec<u8> = (0..len)
            .map(|i| u8::try_from((i.wrapping_mul(37) ^ (i >> 5)) & 0xff).unwrap())
            .collect();
        // carve out a couple of embedded zero regions (crossing a buffer edge).
        for b in data.iter_mut().take(FALLBACK_BUF_SIZE + 4096).skip(100) {
            *b = 0;
        }
        for b in data
            .iter_mut()
            .take(2 * FALLBACK_BUF_SIZE)
            .skip(2 * FALLBACK_BUF_SIZE - 500)
        {
            *b = 0;
        }
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&data).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let copied = dense_copy(&src, &dst, 0, len as u64).unwrap();
        assert_eq!(copied, len as u64);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got.len(), len, "dense copy must size dst to the source");
        assert!(got == data, "dense copy bytes differ from source");
    }

    #[test]
    fn dense_copy_partial_len_sizes_dst_exactly() {
        // when `len` is below the source size, dense_copy copies exactly `len`
        // bytes and ftruncates dst to `len` (matching the sparse path).
        let tmp = tempfile::tempdir().unwrap();
        let full: Vec<u8> = (0u32..8192).map(|i| (i % 251) as u8).collect();
        let len: u64 = 5000;
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&full).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let copied = dense_copy(&src, &dst, 0, len).unwrap();
        assert_eq!(copied, len);
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got.len() as u64, len);
        assert_eq!(got, &full[..usize::try_from(len).unwrap()]);
    }

    #[test]
    fn dense_copy_shrunk_source_not_padded() {
        // mirrors `fallback_shrunk_source_not_padded` for the dense path: a `len`
        // larger than the source must size dst to the actual source end and
        // return the actual bytes, not pad up to `len`.
        let tmp = tempfile::tempdir().unwrap();
        let contents: Vec<u8> = (0u32..3000).map(|i| (i % 240) as u8).collect();
        let s = contents.len() as u64;
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&contents).unwrap();
        src.sync_all().unwrap();
        let dst = make_file(tmp.path(), "dst");
        let copied = dense_copy(&src, &dst, 0, s + 8192).unwrap();
        assert_eq!(
            copied, s,
            "dense copy must return actual source bytes, not the claimed len"
        );
        let dst_meta = std::fs::metadata(tmp.path().join("dst")).unwrap();
        assert_eq!(dst_meta.len(), s, "dst must be sized to the source");
        let got = std::fs::read(tmp.path().join("dst")).unwrap();
        assert_eq!(got, contents);
    }

    #[test]
    fn copies_densely_when_the_initial_probe_is_unsupported() {
        for errno in [nix::errno::Errno::EINVAL, nix::errno::Errno::EOPNOTSUPP] {
            copies_with_seek_results(4, &[(nix::unistd::Whence::SeekData, 4, Err(errno))]);
        }
    }

    #[test]
    fn is_likely_sparse_checks_block_allocation_and_min_size() {
        let zero = SparseMinSize::new(0);
        let default = SparseMinSize::default();
        assert!(!is_likely_sparse(0, 0, zero));
        assert!(!is_likely_sparse(4096, 8, zero));
        assert!(!is_likely_sparse(4096, 16, zero));
        assert!(is_likely_sparse(4096, 0, zero));
        assert!(is_likely_sparse(8192, 8, zero));
        assert!(!is_likely_sparse(u64::MAX, u64::MAX, zero));
        // default 128 KiB threshold filters out smaller files even when blocks == 0
        assert!(!is_likely_sparse(DEFAULT_SPARSE_MIN_SIZE - 1, 0, default));
        assert!(is_likely_sparse(DEFAULT_SPARSE_MIN_SIZE, 0, default));
        assert!(!is_likely_sparse(
            DEFAULT_SPARSE_MIN_SIZE,
            DEFAULT_SPARSE_MIN_SIZE / STAT_BLOCK_SIZE,
            default
        ));
        assert!(is_likely_sparse(
            DEFAULT_SPARSE_MIN_SIZE,
            DEFAULT_SPARSE_MIN_SIZE / STAT_BLOCK_SIZE - 1,
            default
        ));
    }

    #[test]
    fn sparse_min_size_parses_validates_and_round_trips_losslessly() {
        assert_eq!(SparseMinSize::default().get(), DEFAULT_SPARSE_MIN_SIZE);
        assert_eq!(SparseMinSize::default().to_string(), "128KiB");
        assert_eq!(SparseMinSize::new(0).to_string(), "0");
        for (input, expected) in [
            ("0", 0),
            ("0KiB", 0),
            ("1", 1),
            ("4096", 4096),
            ("4097", 4097),
            ("64KiB", 64 * 1024),
            ("128KiB", 128 * 1024),
            ("1MiB", 1024 * 1024),
            ("1GiB", 1024 * 1024 * 1024),
            ("18446744073709551615", u64::MAX),
            ("18446744073709550592", u64::MAX - 1023),
        ] {
            let parsed: SparseMinSize = input.parse().expect(input);
            assert_eq!(parsed.get(), expected, "{input}");
            assert_eq!(
                parsed.to_string().parse::<SparseMinSize>(),
                Ok(parsed),
                "display must round-trip losslessly for {input}"
            );
        }
        for invalid in ["", "-1", "plenty", "1 mile", "18446744073709551616"] {
            assert!(
                invalid.parse::<SparseMinSize>().is_err(),
                "{invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn probe_initial_sparse_extent_classifies_dense_and_sparse_files() {
        let tmp = tempfile::tempdir().unwrap();
        // empty file is dense
        let empty = make_file(tmp.path(), "empty");
        assert_eq!(
            probe_initial_sparse_extent(&empty, 0).unwrap(),
            InitialSparseProbe::Dense
        );
        // fully populated file is dense and must leave cursor rewound to offset 0 for Read fallback
        let mut dense = make_file(tmp.path(), "dense");
        let dense_bytes = vec![0xAB; 16 * 1024];
        dense.write_all(&dense_bytes).unwrap();
        dense.sync_all().unwrap();
        nix::unistd::lseek(dense.as_fd(), 0, nix::unistd::Whence::SeekSet).unwrap();
        assert_eq!(
            probe_initial_sparse_extent(&dense, dense_bytes.len() as u64).unwrap(),
            InitialSparseProbe::Dense
        );
        let mut read_back = Vec::new();
        std::io::Read::read_to_end(&mut dense, &mut read_back).unwrap();
        assert_eq!(
            read_back, dense_bytes,
            "probe_initial_sparse_extent returning Dense must rewind cursor to 0"
        );
        // all-hole file returns Sparse(None)
        let logical = 4 * 1024 * 1024;
        let all_hole = make_file(tmp.path(), "all_hole");
        all_hole.set_len(logical).unwrap();
        all_hole.sync_all().unwrap();
        assert_eq!(
            probe_initial_sparse_extent(&all_hole, logical).unwrap(),
            InitialSparseProbe::Sparse(None)
        );
        // leading-hole file returns Sparse(Some(range)) with start > 0
        let leading_hole = make_file(tmp.path(), "leading_hole");
        leading_hole.set_len(logical).unwrap();
        leading_hole.write_all_at(b"tail", logical - 4).unwrap();
        leading_hole.sync_all().unwrap();
        match probe_initial_sparse_extent(&leading_hole, logical).unwrap() {
            InitialSparseProbe::Sparse(Some(range)) => {
                assert!(range.start > 0 && range.end == logical);
            }
            other => panic!("expected Sparse(Some(_)), got {other:?}"),
        }
        // trailing-hole file returns Sparse(Some(range)) with end < logical
        let trailing_hole = make_file(tmp.path(), "trailing_hole");
        trailing_hole.set_len(logical).unwrap();
        trailing_hole.write_all_at(b"head", 0).unwrap();
        trailing_hole.sync_all().unwrap();
        match probe_initial_sparse_extent(&trailing_hole, logical).unwrap() {
            InitialSparseProbe::Sparse(Some(range)) => {
                assert!(range.start == 0 && range.end < logical);
            }
            other => panic!("expected Sparse(Some(_)), got {other:?}"),
        }
    }

    #[test]
    fn sparse_zero_block_size_parses_validates_and_round_trips_losslessly() {
        assert_eq!(
            SparseZeroBlockSize::default().get(),
            DEFAULT_SPARSE_ZERO_BLOCK_SIZE
        );
        assert_eq!(SparseZeroBlockSize::default().to_string(), "4KiB");
        for (input, expected) in [
            ("1", 1),
            ("4096", 4096),
            ("4097", 4097),
            ("4KiB", 4096),
            ("64KiB", 64 * 1024),
            ("1MiB", 1024 * 1024),
            ("1.0 MiB", 1024 * 1024),
        ] {
            let parsed: SparseZeroBlockSize = input.parse().expect(input);
            assert_eq!(parsed.get(), expected, "{input}");
            assert_eq!(
                parsed.to_string().parse::<SparseZeroBlockSize>(),
                Ok(parsed),
                "display must round-trip losslessly for {input}"
            );
        }
        for invalid in ["", "0", "0KiB", "-1", "plenty", "1 mile"] {
            assert!(
                invalid.parse::<SparseZeroBlockSize>().is_err(),
                "{invalid:?} must be rejected"
            );
        }
        let host_max = u32::MAX as usize;
        assert_eq!(
            SparseZeroBlockSize::parse_for_host_max(&host_max.to_string(), host_max)
                .unwrap()
                .get(),
            host_max
        );
        let err =
            SparseZeroBlockSize::parse_for_host_max(&(host_max as u64 + 1).to_string(), host_max)
                .unwrap_err();
        assert!(err.contains("exceeds this platform's addressable size"));
    }

    #[test]
    fn split_nonzero_runs_coalesces_data_and_skips_zero_blocks() {
        let default_block = SparseZeroBlockSize::default();
        let bs = default_block.get();
        assert!(split_nonzero_runs(100, &[], default_block).next().is_none());
        assert!(
            split_nonzero_runs(0, &vec![0u8; bs * 3], default_block)
                .next()
                .is_none()
        );
        assert!(
            split_nonzero_runs(12, &[0u8; 77], default_block)
                .next()
                .is_none()
        );
        let mut buf = vec![0u8; bs * 5 + 123];
        // block 0: zero, blocks 1..=2: non-zero (must coalesce), block 3: zero,
        // block 4: non-zero, tail 123 bytes: non-zero (must coalesce with block 4)
        buf[bs + 5] = 0x11;
        buf[bs * 2 + 4095] = 0x22;
        buf[bs * 4] = 0x33;
        buf[bs * 5 + 122] = 0x44;
        let runs: Vec<(u64, usize)> = split_nonzero_runs(1024, &buf, default_block)
            .map(|(off, slice)| (off, slice.len()))
            .collect();
        assert_eq!(
            runs,
            vec![
                (1024 + bs as u64, bs * 2),
                (1024 + (bs * 4) as u64, bs + 123),
            ]
        );
        // trailing all-zero partial block is skipped
        let mut trailing_zero = vec![0x55u8; bs + 100];
        trailing_zero[bs..].fill(0);
        let runs: Vec<(u64, usize)> = split_nonzero_runs(0, &trailing_zero, default_block)
            .map(|(off, slice)| (off, slice.len()))
            .collect();
        assert_eq!(runs, vec![(0, bs)]);
    }

    #[test]
    fn split_nonzero_runs_honors_custom_block_granularities_and_avoids_overflow() {
        // 1-byte granularity strips individual zero bytes
        let b1 = SparseZeroBlockSize::new(1).unwrap();
        let runs: Vec<(u64, Vec<u8>)> = split_nonzero_runs(10, &[0, 0, 1, 2, 0, 3, 0], b1)
            .map(|(off, slice)| (off, slice.to_vec()))
            .collect();
        assert_eq!(runs, vec![(12, vec![1, 2]), (15, vec![3])]);
        // non-16-byte-aligned granularities exercise is_all_zero remainder handling
        for grain in [15, 17] {
            let bs = SparseZeroBlockSize::new(grain).unwrap();
            let mut data = vec![0u8; grain * 3];
            data[grain - 1] = 0xAA;
            data[grain * 2] = 0xBB;
            let runs: Vec<(u64, usize)> = split_nonzero_runs(0, &data, bs)
                .map(|(off, slice)| (off, slice.len()))
                .collect();
            assert_eq!(runs, vec![(0, grain), ((grain * 2) as u64, grain)]);
        }
        // larger block size coalesces across smaller zero gaps while skipping full zero blocks
        let mut interspersed = vec![0u8; 80 * 1024];
        interspersed[..4096].fill(0x11);
        // [4 KiB..8 KiB) is a 4 KiB zero gap
        interspersed[8 * 1024..12 * 1024].fill(0x22);
        // [12 KiB..76 KiB) is 64 KiB of zeros
        interspersed[76 * 1024..80 * 1024].fill(0x33);
        let runs_4k: Vec<(u64, usize)> =
            split_nonzero_runs(0, &interspersed, SparseZeroBlockSize::new(4096).unwrap())
                .map(|(off, slice)| (off, slice.len()))
                .collect();
        assert_eq!(
            runs_4k,
            vec![(0, 4096), (8 * 1024, 4096), (76 * 1024, 4096)]
        );
        let runs_16k: Vec<(u64, usize)> = split_nonzero_runs(
            0,
            &interspersed,
            SparseZeroBlockSize::new(16 * 1024).unwrap(),
        )
        .map(|(off, slice)| (off, slice.len()))
        .collect();
        assert_eq!(runs_16k, vec![(0, 16 * 1024), (64 * 1024, 16 * 1024)]);
        // usize::MAX never overflows pos + block_size
        let max_bs = SparseZeroBlockSize::new(usize::MAX).unwrap();
        assert!(split_nonzero_runs(0, &[0u8; 64], max_bs).next().is_none());
        let runs_max: Vec<(u64, usize)> = split_nonzero_runs(0, &interspersed, max_bs)
            .map(|(off, slice)| (off, slice.len()))
            .collect();
        assert_eq!(runs_max, vec![(0, interspersed.len())]);
    }

    #[test]
    fn copy_data_extent_respects_configured_zero_scan_granularity() {
        struct RecordingFile {
            bytes: std::cell::RefCell<Vec<u8>>,
            writes: std::cell::RefCell<Vec<(u64, usize)>>,
        }
        impl FileExt for RecordingFile {
            fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
                let bytes = self.bytes.borrow();
                let start = usize::try_from(offset).unwrap().min(bytes.len());
                let n = (bytes.len() - start).min(buf.len());
                buf[..n].copy_from_slice(&bytes[start..start + n]);
                Ok(n)
            }
            fn write_at(&self, buf: &[u8], offset: u64) -> std::io::Result<usize> {
                self.writes.borrow_mut().push((offset, buf.len()));
                let mut bytes = self.bytes.borrow_mut();
                let start = usize::try_from(offset).unwrap();
                let end = start + buf.len();
                if bytes.len() < end {
                    bytes.resize(end, 0);
                }
                bytes[start..end].copy_from_slice(buf);
                Ok(buf.len())
            }
        }
        let mut src_bytes = vec![0u8; 80 * 1024];
        src_bytes[..4096].fill(0xAA);
        src_bytes[8 * 1024..12 * 1024].fill(0xBB);
        src_bytes[76 * 1024..80 * 1024].fill(0xCC);
        let src = RecordingFile {
            bytes: std::cell::RefCell::new(src_bytes.clone()),
            writes: std::cell::RefCell::new(Vec::new()),
        };
        let mut buf = vec![0u8; src_bytes.len()];
        let dst_4k = RecordingFile {
            bytes: std::cell::RefCell::new(Vec::new()),
            writes: std::cell::RefCell::new(Vec::new()),
        };
        copy_data_extent(
            &src,
            &dst_4k,
            0,
            src_bytes.len() as u64,
            &mut buf,
            SparsePolicy::Always(SparseZeroBlockSize::new(4096).unwrap()),
        )
        .unwrap();
        assert_eq!(
            *dst_4k.writes.borrow(),
            vec![(0, 4096), (8 * 1024, 4096), (76 * 1024, 4096)]
        );
        assert_eq!(*dst_4k.bytes.borrow(), src_bytes);
        let dst_16k = RecordingFile {
            bytes: std::cell::RefCell::new(Vec::new()),
            writes: std::cell::RefCell::new(Vec::new()),
        };
        copy_data_extent(
            &src,
            &dst_16k,
            0,
            src_bytes.len() as u64,
            &mut buf,
            SparsePolicy::Always(SparseZeroBlockSize::new(16 * 1024).unwrap()),
        )
        .unwrap();
        assert_eq!(
            *dst_16k.writes.borrow(),
            vec![(0, 16 * 1024), (64 * 1024, 16 * 1024)]
        );
        assert_eq!(*dst_16k.bytes.borrow(), src_bytes);
    }

    #[test]
    fn sparse_always_punches_holes_from_dense_zero_blocks() {
        let tmp = tempfile::tempdir().unwrap();
        // 8 MiB file with allocated zero blocks in the middle and tail
        let logical: usize = 8 * 1024 * 1024;
        let mut data = vec![0u8; logical];
        data[..16].copy_from_slice(b"HEAD-dense-zeros");
        data[4 * 1024 * 1024..4 * 1024 * 1024 + 6].copy_from_slice(b"MIDDLE");
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&data).unwrap();
        src.sync_all().unwrap();
        assert!(
            src.metadata().unwrap().blocks() * 512 >= logical as u64,
            "source fixture must be densely allocated"
        );
        // even when SEEK_DATA is unsupported, SparsePolicy::Always turns zero blocks into holes
        let dst = make_file(tmp.path(), "dst");
        let src_blocks = src.metadata().unwrap().blocks();
        let copied = copy_sparse_fallback_with_seek(
            &src,
            &dst,
            0,
            logical as u64,
            src_blocks,
            SparsePolicy::Always(SparseZeroBlockSize::default()),
            |offset, whence| match whence {
                nix::unistd::Whence::SeekData | nix::unistd::Whence::SeekHole => {
                    Err(nix::errno::Errno::EOPNOTSUPP)
                }
                _ => nix::unistd::lseek(src.as_fd(), offset, whence),
            },
        )
        .unwrap();
        assert_eq!(copied, logical as u64);
        assert_eq!(std::fs::read(tmp.path().join("dst")).unwrap(), data);
        let dst_allocated = dst.metadata().unwrap().blocks() * 512;
        assert!(
            dst_allocated < (logical as u64) / 2,
            "SparsePolicy::Always should punch holes: dst_allocated={dst_allocated}, logical={logical}"
        );
    }

    #[test]
    fn sparse_never_writes_holes_densely() {
        let tmp = tempfile::tempdir().unwrap();
        let logical: u64 = 8 * 1024 * 1024;
        let src = make_file(tmp.path(), "src");
        src.set_len(logical).unwrap();
        src.write_all_at(b"head", 0).unwrap();
        src.write_all_at(b"tail", 4 * 1024 * 1024).unwrap();
        src.sync_all().unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        assert!(src_blocks * 512 < 6 * 1024 * 1024);
        let dst = make_file(tmp.path(), "dst");
        let copied = copy_file_data(
            &src,
            &dst,
            logical,
            src_blocks,
            ReflinkMode::Never,
            SparsePolicy::Never,
            BufferRetentionLimit::default(),
        )
        .unwrap();
        assert_eq!(copied, logical);
        assert_eq!(
            std::fs::read(tmp.path().join("dst")).unwrap(),
            std::fs::read(tmp.path().join("src")).unwrap()
        );
        assert_eq!(
            probe_initial_sparse_extent(&dst, logical).unwrap(),
            InitialSparseProbe::Dense,
            "SparsePolicy::Never must write all bytes densely with no kernel holes"
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "six-case sequential sparse-policy matrix test covering Auto, Always, Never, and partial fallback"
    )]
    fn auto_sparse_fallback_skips_seek_probes_for_dense_and_small_files() {
        let tmp = tempfile::tempdir().unwrap();
        let small_len: u64 = 64 * 1024;
        let large_len: u64 = 256 * 1024;
        let small_src = source_of(tmp.path(), "small", usize::try_from(small_len).unwrap());
        let large_src = source_of(tmp.path(), "large", usize::try_from(large_len).unwrap());
        let small_expected = std::fs::read(tmp.path().join("small")).unwrap();
        let large_expected = std::fs::read(tmp.path().join("large")).unwrap();
        let default_auto = SparsePolicy::Auto(SparseMinSize::default());
        // 1. sparse file below 128 KiB min_size skips SEEK_DATA/SEEK_HOLE completely
        let dst_small = make_file(tmp.path(), "dst_small");
        let copied = copy_sparse_fallback_with_seek(
            &small_src,
            &dst_small,
            0,
            small_len,
            0,
            default_auto,
            |offset, whence| match whence {
                nix::unistd::Whence::SeekEnd => {
                    nix::unistd::lseek(small_src.as_fd(), offset, whence)
                }
                other => panic!("unexpected seek probe for small file: {other:?}"),
            },
        )
        .unwrap();
        assert_eq!(copied, small_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_small")).unwrap(),
            small_expected
        );
        // 2. dense file >= 128 KiB (st_blocks * 512 == size) skips SEEK_DATA/SEEK_HOLE completely
        let dst_dense = make_file(tmp.path(), "dst_dense");
        let copied = copy_sparse_fallback_with_seek(
            &large_src,
            &dst_dense,
            0,
            large_len,
            large_len / STAT_BLOCK_SIZE,
            default_auto,
            |offset, whence| match whence {
                nix::unistd::Whence::SeekEnd => {
                    nix::unistd::lseek(large_src.as_fd(), offset, whence)
                }
                other => panic!("unexpected seek probe for dense file: {other:?}"),
            },
        )
        .unwrap();
        assert_eq!(copied, large_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_dense")).unwrap(),
            large_expected
        );
        // 3. sparse candidate >= 128 KiB (st_blocks * 512 < size) DOES probe SEEK_DATA/SEEK_HOLE
        let mut probed = false;
        let dst_sparse = make_file(tmp.path(), "dst_sparse");
        let copied = copy_sparse_fallback_with_seek(
            &large_src,
            &dst_sparse,
            0,
            large_len,
            8,
            default_auto,
            |offset, whence| {
                if matches!(
                    whence,
                    nix::unistd::Whence::SeekData | nix::unistd::Whence::SeekHole
                ) {
                    probed = true;
                }
                nix::unistd::lseek(large_src.as_fd(), offset, whence)
            },
        )
        .unwrap();
        assert!(
            probed,
            "sparse candidate >= min_size must probe SEEK_DATA/SEEK_HOLE"
        );
        assert_eq!(copied, large_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_sparse")).unwrap(),
            large_expected
        );
        // 4. --sparse=always still probes small dense files (min_size applies only to auto)
        let mut always_probed = false;
        let dst_always = make_file(tmp.path(), "dst_always");
        let copied = copy_sparse_fallback_with_seek(
            &small_src,
            &dst_always,
            0,
            small_len,
            small_len / STAT_BLOCK_SIZE,
            SparsePolicy::Always(SparseZeroBlockSize::default()),
            |offset, whence| {
                if matches!(
                    whence,
                    nix::unistd::Whence::SeekData | nix::unistd::Whence::SeekHole
                ) {
                    always_probed = true;
                }
                nix::unistd::lseek(small_src.as_fd(), offset, whence)
            },
        )
        .unwrap();
        assert!(always_probed, "Always must probe even below Auto min_size");
        assert_eq!(copied, small_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_always")).unwrap(),
            small_expected
        );
        // 5. --sparse=never skips SEEK_DATA/SEEK_HOLE even on a sparse candidate >= min_size
        let dst_never = make_file(tmp.path(), "dst_never");
        let copied = copy_sparse_fallback_with_seek(
            &large_src,
            &dst_never,
            0,
            large_len,
            0,
            SparsePolicy::Never,
            |offset, whence| match whence {
                nix::unistd::Whence::SeekEnd => {
                    nix::unistd::lseek(large_src.as_fd(), offset, whence)
                }
                other => panic!("unexpected seek probe under Never: {other:?}"),
            },
        )
        .unwrap();
        assert_eq!(copied, large_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_never")).unwrap(),
            large_expected
        );
        // 6. partial copy_file_range fallback (start > 0 where len - start < min_size) still uses
        // full logical `len` so it stays dimensionally consistent with full-file `src_blocks`
        let start = large_len - 32 * 1024;
        let mut dst_partial = make_file(tmp.path(), "dst_partial");
        dst_partial
            .write_all(&large_expected[..usize::try_from(start).unwrap()])
            .unwrap();
        let mut partial_probed = false;
        let copied = copy_sparse_fallback_with_seek(
            &large_src,
            &dst_partial,
            start,
            large_len,
            8,
            default_auto,
            |offset, whence| {
                if matches!(
                    whence,
                    nix::unistd::Whence::SeekData | nix::unistd::Whence::SeekHole
                ) {
                    partial_probed = true;
                }
                nix::unistd::lseek(large_src.as_fd(), offset, whence)
            },
        )
        .unwrap();
        assert!(
            partial_probed,
            "partial fallback on sparse file >= min_size must still probe SEEK_DATA/SEEK_HOLE"
        );
        assert_eq!(copied, large_len);
        assert_eq!(
            std::fs::read(tmp.path().join("dst_partial")).unwrap(),
            large_expected
        );
    }

    #[test]
    fn reflink_auto_still_attempts_copy_file_range_under_all_sparse_modes() {
        let tmp = tempfile::tempdir().unwrap();
        let contents = vec![0u8; 64 * 1024];
        let mut src = make_file(tmp.path(), "src");
        src.write_all(&contents).unwrap();
        let src_blocks = src.metadata().unwrap().blocks();
        for (name, sparse) in [
            ("auto", SparsePolicy::default()),
            (
                "always",
                SparsePolicy::Always(SparseZeroBlockSize::default()),
            ),
            ("never", SparsePolicy::Never),
        ] {
            let dst = make_file(tmp.path(), &format!("dst_{name}"));
            let before = crate::testutils::copy_file_range_calls();
            let copied = copy_file_data(
                &src,
                &dst,
                contents.len() as u64,
                src_blocks,
                ReflinkMode::Auto,
                sparse,
                BufferRetentionLimit::default(),
            )
            .unwrap();
            assert_eq!(copied, contents.len() as u64);
            assert!(
                crate::testutils::copy_file_range_calls() > before,
                "ReflinkMode::Auto must try copy_file_range first for sparse={sparse:?}"
            );
            assert_eq!(
                std::fs::read(tmp.path().join(format!("dst_{name}"))).unwrap(),
                contents
            );
        }
    }
}
