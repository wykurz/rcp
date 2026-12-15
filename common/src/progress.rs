use tracing::instrument;

/// Number of shards for the counter. More shards reduce contention but increase memory.
/// 64 shards × 128 bytes = 8KB per counter, which virtually eliminates contention.
const NUM_SHARDS: usize = 64;

/// Atomic counter padded to cache line size to prevent false sharing.
/// Each shard lives on its own cache line so concurrent updates from different
/// threads don't cause cache invalidation.
/// Uses 128B alignment to support both x86-64 (64B) and ARM (128B) cache lines.
#[repr(align(128))]
struct PaddedAtomicU64(std::sync::atomic::AtomicU64);

/// Global counter for assigning shard indices to threads.
/// Each thread gets a unique index (mod `NUM_SHARDS`) on first access.
static NEXT_SHARD_INDEX: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    /// Per-thread shard index, assigned once on first access.
    /// Uses modulo to wrap around when more threads than shards.
    static MY_SHARD: usize =
        NEXT_SHARD_INDEX.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % NUM_SHARDS;
}

/// Sharded atomic counter optimized for concurrent access from multiple threads.
///
/// Uses cache-line-padded shards to prevent false sharing. Each thread is assigned
/// a shard index, so updates from different threads typically hit different cache lines.
///
/// This design handles interleaved access to multiple counters efficiently - unlike
/// a single-slot cache approach, there's no "cache thrashing" when alternating between
/// counters.
///
/// # Memory
///
/// Each counter uses `NUM_SHARDS` × 128 bytes = 8KB (with 64 shards).
/// This is larger than a simple `AtomicU64` but virtually eliminates contention.
pub struct TlsCounter {
    // heap-allocated so constructing a Progress (22 counters = ~176 KiB) never blows small
    // thread stacks in debug/musl builds while keeping all 64 128-byte-aligned shards contiguous
    shards: Box<[PaddedAtomicU64; NUM_SHARDS]>,
}

impl TlsCounter {
    /// Creates a zero-initialized sharded counter.
    #[must_use]
    pub fn new() -> Self {
        let shards: Box<[PaddedAtomicU64; NUM_SHARDS]> = (0..NUM_SHARDS)
            .map(|_| PaddedAtomicU64(std::sync::atomic::AtomicU64::new(0)))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("shard vec has NUM_SHARDS elements"));
        Self { shards }
    }

    /// Adds `value` to the calling thread's shard.
    pub fn add(&self, value: u64) {
        let shard = MY_SHARD.with(|&s| s);
        self.shards[shard]
            .0
            .fetch_add(value, std::sync::atomic::Ordering::Relaxed);
    }

    /// Increments the calling thread's shard by `1`.
    pub fn inc(&self) {
        self.add(1);
    }

    /// Sums all shards to return the counter's approximate total value.
    #[must_use]
    pub fn get(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.0.load(std::sync::atomic::Ordering::Relaxed))
            .sum()
    }
}

impl std::fmt::Debug for TlsCounter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsCounter")
            .field("value", &self.get())
            .finish()
    }
}

impl Default for TlsCounter {
    fn default() -> Self {
        Self::new()
    }
}

/// Paired sharded counters tracking started and finished operations.
#[derive(Debug)]
pub struct ProgressCounter {
    started: TlsCounter,
    finished: TlsCounter,
}

impl Default for ProgressCounter {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII guard that increments a [`ProgressCounter`]'s started count on creation and finished count
/// on drop.
#[derive(Debug)]
pub struct ProgressGuard<'a> {
    progress: &'a ProgressCounter,
}

impl<'a> ProgressGuard<'a> {
    /// Records an operation start and returns a guard that records completion when dropped.
    #[must_use]
    pub fn new(progress: &'a ProgressCounter) -> Self {
        progress.started.inc();
        Self { progress }
    }
}

impl Drop for ProgressGuard<'_> {
    fn drop(&mut self) {
        self.progress.finished.inc();
    }
}

/// Snapshot of started and finished operation counts from a [`ProgressCounter`].
#[derive(Clone, Copy, Debug)]
pub struct Status {
    /// Total operations started so far (clamped to be at least `finished`).
    pub started: u64,
    /// Total operations completed so far.
    pub finished: u64,
}

impl ProgressCounter {
    /// Creates a new counter with zero started and finished operations.
    #[must_use]
    pub fn new() -> Self {
        Self {
            started: TlsCounter::new(),
            finished: TlsCounter::new(),
        }
    }

    /// Starts tracking an in-flight operation and returns its RAII completion guard.
    #[must_use]
    pub fn guard(&self) -> ProgressGuard<'_> {
        ProgressGuard::new(self)
    }

    /// Reads the current started and finished counts, clamping inversions caused by relaxed reads.
    #[instrument]
    pub fn get(&self) -> Status {
        let mut status = Status {
            started: self.started.get(),
            finished: self.finished.get(),
        };
        if status.finished > status.started {
            tracing::debug!(
                "Progress inversion - started: {}, finished {}",
                status.started,
                status.finished
            );
            status.started = status.finished;
        }
        status
    }
}

/// Live process-wide progress counters across all file, symlink, directory, and removal operations.
#[derive(Debug)]
pub struct Progress {
    /// Started and finished operation counter.
    pub ops: ProgressCounter,
    /// Total file payload bytes copied.
    pub bytes_copied: TlsCounter,
    /// Number of hard links created.
    pub hard_links_created: TlsCounter,
    /// Number of regular files copied (or generated).
    pub files_copied: TlsCounter,
    /// Number of symbolic links created.
    pub symlinks_created: TlsCounter,
    /// Number of directories created.
    pub directories_created: TlsCounter,
    /// Number of regular files whose metadata was changed.
    pub files_changed: TlsCounter,
    /// Number of symbolic links whose metadata was changed.
    pub symlinks_changed: TlsCounter,
    /// Number of directories whose metadata was changed.
    pub directories_changed: TlsCounter,
    /// Number of regular files left unchanged.
    pub files_unchanged: TlsCounter,
    /// Number of symbolic links left unchanged.
    pub symlinks_unchanged: TlsCounter,
    /// Number of directories left unchanged.
    pub directories_unchanged: TlsCounter,
    /// Number of hard links left unchanged.
    pub hard_links_unchanged: TlsCounter,
    /// Number of regular files removed.
    pub files_removed: TlsCounter,
    /// Number of symbolic links removed.
    pub symlinks_removed: TlsCounter,
    /// Number of directories removed.
    pub directories_removed: TlsCounter,
    /// Total bytes reclaimed from removed files.
    pub bytes_removed: TlsCounter,
    /// Number of regular files skipped (e.g. by filter rules).
    pub files_skipped: TlsCounter,
    /// Number of symbolic links skipped.
    pub symlinks_skipped: TlsCounter,
    /// Number of directories skipped.
    pub directories_skipped: TlsCounter,
    /// Number of special files (FIFOs, sockets, device nodes) skipped.
    pub specials_skipped: TlsCounter,
    start_time: std::time::Instant,
}

impl Progress {
    /// Creates a new zeroed progress tracker stamped with the current start time.
    #[must_use]
    pub fn new() -> Self {
        Self {
            ops: ProgressCounter::default(),
            bytes_copied: TlsCounter::default(),
            hard_links_created: TlsCounter::default(),
            files_copied: TlsCounter::default(),
            symlinks_created: TlsCounter::default(),
            directories_created: TlsCounter::default(),
            files_changed: TlsCounter::default(),
            symlinks_changed: TlsCounter::default(),
            directories_changed: TlsCounter::default(),
            files_unchanged: TlsCounter::default(),
            symlinks_unchanged: TlsCounter::default(),
            directories_unchanged: TlsCounter::default(),
            hard_links_unchanged: TlsCounter::default(),
            files_removed: TlsCounter::default(),
            symlinks_removed: TlsCounter::default(),
            directories_removed: TlsCounter::default(),
            bytes_removed: TlsCounter::default(),
            files_skipped: TlsCounter::default(),
            symlinks_skipped: TlsCounter::default(),
            directories_skipped: TlsCounter::default(),
            specials_skipped: TlsCounter::default(),
            start_time: std::time::Instant::now(),
        }
    }

    /// Returns the elapsed wall-clock duration since this tracker was created.
    #[must_use]
    pub fn get_duration(&self) -> std::time::Duration {
        self.start_time.elapsed()
    }
}

impl Default for Progress {
    fn default() -> Self {
        Self::new()
    }
}

/// One observed pair of cumulative work counters on the reporting host's monotonic clock.
#[derive(Debug, serde::Serialize)]
#[serde(tag = "schema", rename = "rcp-progress-v1")]
pub(super) struct WorkProgress {
    monotonic_ns: u64,
    files_copied: u64,
    hard_links_created: u64,
}

impl WorkProgress {
    pub(super) fn observe(files_copied: u64, hard_links_created: u64) -> Self {
        let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
        Self {
            monotonic_ns: u64::try_from(now.tv_sec)
                .expect("monotonic clock seconds are non-negative")
                * 1_000_000_000
                + u64::try_from(now.tv_nsec).expect("monotonic clock nanoseconds are non-negative"),
            files_copied,
            hard_links_created,
        }
    }

    pub(super) fn write_line(self) -> std::io::Result<()> {
        use std::io::Write;
        let mut line = serde_json::to_vec(&self)?;
        line.push(b'\n');
        std::io::stderr().write_all(&line)
    }
}

/// Latest destination and source counters received by the master.
#[derive(Debug, Default)]
pub struct RemoteProgress {
    /// Current values for the human-readable two-endpoint display.
    pub counters: enum_map::EnumMap<crate::RcpdType, SerializableProgress>,
    pub(super) new_destination: Option<WorkProgress>,
}

impl RemoteProgress {
    /// Keep the last frame for each role and timestamp destination work on receipt.
    pub fn record(&mut self, role: crate::RcpdType, counters: SerializableProgress) {
        if role == crate::RcpdType::Destination {
            self.new_destination = Some(WorkProgress::observe(
                counters.files_copied,
                counters.hard_links_created,
            ));
        }
        self.counters[role] = counters;
    }

    /// Return the current counters and consume the newest pending destination observation.
    #[must_use]
    pub fn take_snapshot(&mut self) -> Self {
        Self {
            counters: self.counters.clone(),
            new_destination: self.new_destination.take(),
        }
    }
}

/// Wire-serializable snapshot of [`Progress`] counters emitted by remote daemons.
#[expect(
    missing_copy_implementations,
    reason = "SerializableProgress is 168 bytes and serialized over the wire; explicit Clone avoids accidental large copies"
)]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SerializableProgress {
    /// Total operations started.
    pub ops_started: u64,
    /// Total operations finished.
    pub ops_finished: u64,
    /// Total file payload bytes copied.
    pub bytes_copied: u64,
    /// Number of hard links created.
    pub hard_links_created: u64,
    /// Number of regular files copied.
    pub files_copied: u64,
    /// Number of symbolic links created.
    pub symlinks_created: u64,
    /// Number of directories created.
    pub directories_created: u64,
    /// Number of regular files left unchanged.
    pub files_unchanged: u64,
    /// Number of symbolic links left unchanged.
    pub symlinks_unchanged: u64,
    /// Number of directories left unchanged.
    pub directories_unchanged: u64,
    /// Number of hard links left unchanged.
    pub hard_links_unchanged: u64,
    /// Number of regular files removed.
    pub files_removed: u64,
    /// Number of symbolic links removed.
    pub symlinks_removed: u64,
    /// Number of directories removed.
    pub directories_removed: u64,
    /// Total bytes reclaimed from removed files.
    pub bytes_removed: u64,
    /// Number of regular files skipped.
    pub files_skipped: u64,
    /// Number of symbolic links skipped.
    pub symlinks_skipped: u64,
    /// Number of directories skipped.
    pub directories_skipped: u64,
    /// Number of special files skipped.
    pub specials_skipped: u64,
    /// Wall-clock timestamp when this snapshot was captured.
    pub current_time: std::time::SystemTime,
}

impl Default for SerializableProgress {
    fn default() -> Self {
        Self {
            ops_started: 0,
            ops_finished: 0,
            bytes_copied: 0,
            hard_links_created: 0,
            files_copied: 0,
            symlinks_created: 0,
            directories_created: 0,
            files_unchanged: 0,
            symlinks_unchanged: 0,
            directories_unchanged: 0,
            hard_links_unchanged: 0,
            files_removed: 0,
            symlinks_removed: 0,
            directories_removed: 0,
            bytes_removed: 0,
            files_skipped: 0,
            symlinks_skipped: 0,
            directories_skipped: 0,
            specials_skipped: 0,
            current_time: std::time::SystemTime::now(),
        }
    }
}

impl From<&Progress> for SerializableProgress {
    /// Creates a `SerializableProgress` from a Progress, capturing the current time at the moment of conversion
    fn from(progress: &Progress) -> Self {
        let ops = progress.ops.get();
        Self {
            ops_started: ops.started,
            ops_finished: ops.finished,
            bytes_copied: progress.bytes_copied.get(),
            hard_links_created: progress.hard_links_created.get(),
            files_copied: progress.files_copied.get(),
            symlinks_created: progress.symlinks_created.get(),
            directories_created: progress.directories_created.get(),
            files_unchanged: progress.files_unchanged.get(),
            symlinks_unchanged: progress.symlinks_unchanged.get(),
            directories_unchanged: progress.directories_unchanged.get(),
            hard_links_unchanged: progress.hard_links_unchanged.get(),
            files_removed: progress.files_removed.get(),
            symlinks_removed: progress.symlinks_removed.get(),
            directories_removed: progress.directories_removed.get(),
            bytes_removed: progress.bytes_removed.get(),
            files_skipped: progress.files_skipped.get(),
            symlinks_skipped: progress.symlinks_skipped.get(),
            directories_skipped: progress.directories_skipped.get(),
            specials_skipped: progress.specials_skipped.get(),
            current_time: std::time::SystemTime::now(),
        }
    }
}

/// Trait implemented by per-tool progress printers.
///
/// Each tool has its own printer that only renders sections relevant to what
/// the tool actually does (e.g. `rrm` has no COPIED section; `rcmp` only shows
/// OPS). Prefer adding a new specialized printer over extending a shared one.
pub trait LocalProgressReport: Send {
    /// Renders a multi-line progress report and advances the printer's rate window.
    ///
    /// # Errors
    ///
    /// Returns an error if formatting or reading progress state fails.
    fn print(&mut self) -> anyhow::Result<String>;
}

/// Selects which tool-specific printer to instantiate for a local progress run.
#[derive(Copy, Clone, Debug)]
pub enum LocalProgressKind {
    /// Local copy (`rcp`).
    Copy,
    /// Removal (`rrm`).
    Remove,
    /// Hard-link/copy (`rlink`).
    Link,
    /// Tree comparison (`rcmp`).
    Compare,
    /// Synthetic file generation (`filegen`).
    Filegen,
    /// Metadata modification (`rchm`).
    Modify,
}

#[expect(
    clippy::cast_precision_loss,
    reason = "progress rate display tolerates f64 mantissa rounding on u64 counters"
)]
fn ops_rates(
    progress: &Progress,
    last_ops: u64,
    last_update: std::time::Instant,
    now: std::time::Instant,
) -> (Status, f64, f64) {
    let ops = progress.ops.get();
    let total_secs = progress.get_duration().as_secs_f64();
    let curr_secs = (now - last_update).as_secs_f64();
    let average = if total_secs > 0.0 {
        ops.finished as f64 / total_secs
    } else {
        0.0
    };
    let current = if curr_secs > 0.0 {
        (ops.finished - last_ops) as f64 / curr_secs
    } else {
        0.0
    };
    (ops, average, current)
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "display byte-per-second rates are clamped non-negative and saturate cleanly into ByteSize(u64)"
)]
fn rate_to_bytesize(rate: f64) -> bytesize::ByteSize {
    bytesize::ByteSize(rate.max(0.0) as u64)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "progress rate display tolerates f64 mantissa rounding on u64 byte counters"
)]
fn bytes_rates(
    total: u64,
    last: u64,
    total_secs: f64,
    curr_secs: f64,
) -> (bytesize::ByteSize, bytesize::ByteSize) {
    let average = if total_secs > 0.0 {
        total as f64 / total_secs
    } else {
        0.0
    };
    let current = if curr_secs > 0.0 {
        (total - last) as f64 / curr_secs
    } else {
        0.0
    };
    (rate_to_bytesize(average), rate_to_bytesize(current))
}

/// Progress printer for `rcp` (local copy). Shows COPIED/UNCHANGED/REMOVED/SKIPPED
/// for files, symlinks, and directories. Hard-link counters are omitted because
/// `rcp` never creates hard links.
#[derive(Debug)]
pub struct CopyProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_bytes: u64,
    last_update: std::time::Instant,
}

impl<'a> CopyProgressPrinter<'a> {
    /// Creates a new copy progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_bytes: progress.bytes_copied.get(),
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for CopyProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        let bytes = self.progress.bytes_copied.get();
        let total_secs = self.progress.get_duration().as_secs_f64();
        let curr_secs = (now - self.last_update).as_secs_f64();
        let (avg_bytes, cur_bytes) = bytes_rates(bytes, self.last_bytes, total_secs, curr_secs);
        self.last_ops = ops.finished;
        self.last_bytes = bytes;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            -----------------------\n\
            COPIED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:   {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            UNCHANGED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            REMOVED:\n\
            bytes:       {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            SKIPPED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            specials:    {:>10}",
            ops.started - ops.finished,
            avg_ops,
            cur_ops,
            avg_bytes,
            cur_bytes,
            bytesize::ByteSize(bytes),
            self.progress.files_copied.get(),
            self.progress.symlinks_created.get(),
            self.progress.directories_created.get(),
            self.progress.files_unchanged.get(),
            self.progress.symlinks_unchanged.get(),
            self.progress.directories_unchanged.get(),
            bytesize::ByteSize(self.progress.bytes_removed.get()),
            self.progress.files_removed.get(),
            self.progress.symlinks_removed.get(),
            self.progress.directories_removed.get(),
            self.progress.files_skipped.get(),
            self.progress.symlinks_skipped.get(),
            self.progress.directories_skipped.get(),
            self.progress.specials_skipped.get(),
        ))
    }
}

/// Progress printer for `rrm`. Only shows REMOVED and SKIPPED — `rrm` never
/// creates, copies, or leaves entries unchanged.
#[derive(Debug)]
pub struct RemoveProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_bytes_removed: u64,
    last_update: std::time::Instant,
}

impl<'a> RemoveProgressPrinter<'a> {
    /// Creates a new removal progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_bytes_removed: progress.bytes_removed.get(),
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for RemoveProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        let bytes_removed = self.progress.bytes_removed.get();
        let total_secs = self.progress.get_duration().as_secs_f64();
        let curr_secs = (now - self.last_update).as_secs_f64();
        let (avg_bytes, cur_bytes) = bytes_rates(
            bytes_removed,
            self.last_bytes_removed,
            total_secs,
            curr_secs,
        );
        self.last_ops = ops.finished;
        self.last_bytes_removed = bytes_removed;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            -----------------------\n\
            REMOVED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:       {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            SKIPPED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}",
            ops.started - ops.finished,
            avg_ops,
            cur_ops,
            avg_bytes,
            cur_bytes,
            bytesize::ByteSize(bytes_removed),
            self.progress.files_removed.get(),
            self.progress.symlinks_removed.get(),
            self.progress.directories_removed.get(),
            self.progress.files_skipped.get(),
            self.progress.symlinks_skipped.get(),
            self.progress.directories_skipped.get(),
        ))
    }
}

/// Progress printer for `rchm`. Reports CHANGED / UNCHANGED / SKIPPED counts per
/// entry type; rchm performs only metadata ops, so there are no byte counters.
#[derive(Debug)]
pub struct ModifyProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_update: std::time::Instant,
}

impl<'a> ModifyProgressPrinter<'a> {
    /// Creates a new metadata-modification progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for ModifyProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        self.last_ops = ops.finished;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            -----------------------\n\
            CHANGED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            UNCHANGED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            SKIPPED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}",
            ops.started - ops.finished,
            avg_ops,
            cur_ops,
            self.progress.files_changed.get(),
            self.progress.symlinks_changed.get(),
            self.progress.directories_changed.get(),
            self.progress.files_unchanged.get(),
            self.progress.symlinks_unchanged.get(),
            self.progress.directories_unchanged.get(),
            self.progress.files_skipped.get(),
            self.progress.symlinks_skipped.get(),
            self.progress.directories_skipped.get(),
        ))
    }
}

/// Progress printer for `rlink`. Like [`CopyProgressPrinter`] but also reports
/// hard-link counters, since `rlink`'s primary output is hard links (with copies
/// as a fallback for `--update` changes).
#[derive(Debug)]
pub struct LinkProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_bytes: u64,
    last_update: std::time::Instant,
}

impl<'a> LinkProgressPrinter<'a> {
    /// Creates a new hard-link progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_bytes: progress.bytes_copied.get(),
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for LinkProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        let bytes = self.progress.bytes_copied.get();
        let total_secs = self.progress.get_duration().as_secs_f64();
        let curr_secs = (now - self.last_update).as_secs_f64();
        let (avg_bytes, cur_bytes) = bytes_rates(bytes, self.last_bytes, total_secs, curr_secs);
        self.last_ops = ops.finished;
        self.last_bytes = bytes;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            -----------------------\n\
            LINKED / COPIED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:   {:>10}\n\
            hard-links:  {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            UNCHANGED:\n\
            hard-links:  {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            REMOVED:\n\
            bytes:       {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            -----------------------\n\
            SKIPPED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            specials:    {:>10}",
            ops.started - ops.finished,
            avg_ops,
            cur_ops,
            avg_bytes,
            cur_bytes,
            bytesize::ByteSize(bytes),
            self.progress.hard_links_created.get(),
            self.progress.files_copied.get(),
            self.progress.symlinks_created.get(),
            self.progress.directories_created.get(),
            self.progress.hard_links_unchanged.get(),
            self.progress.files_unchanged.get(),
            self.progress.symlinks_unchanged.get(),
            self.progress.directories_unchanged.get(),
            bytesize::ByteSize(self.progress.bytes_removed.get()),
            self.progress.files_removed.get(),
            self.progress.symlinks_removed.get(),
            self.progress.directories_removed.get(),
            self.progress.files_skipped.get(),
            self.progress.symlinks_skipped.get(),
            self.progress.directories_skipped.get(),
            self.progress.specials_skipped.get(),
        ))
    }
}

/// Progress printer for `rcmp`. Compare operations only drive the ops counter —
/// they don't copy, remove, or modify anything — so only OPS is shown.
#[derive(Debug)]
pub struct CompareProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_update: std::time::Instant,
}

impl<'a> CompareProgressPrinter<'a> {
    /// Creates a new comparison progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for CompareProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        self.last_ops = ops.finished;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            compared: {:>9}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s",
            ops.started - ops.finished,
            ops.finished,
            avg_ops,
            cur_ops,
        ))
    }
}

/// Progress printer for `filegen`. Shows a GENERATED section instead of COPIED,
/// because `filegen` creates files and directories rather than copying them.
#[derive(Debug)]
pub struct FilegenProgressPrinter<'a> {
    progress: &'a Progress,
    last_ops: u64,
    last_bytes: u64,
    last_update: std::time::Instant,
}

impl<'a> FilegenProgressPrinter<'a> {
    /// Creates a new file-generation progress printer borrowing `progress`.
    #[must_use]
    pub fn new(progress: &'a Progress) -> Self {
        Self {
            progress,
            last_ops: progress.ops.get().finished,
            last_bytes: progress.bytes_copied.get(),
            last_update: std::time::Instant::now(),
        }
    }
}

impl LocalProgressReport for FilegenProgressPrinter<'_> {
    fn print(&mut self) -> anyhow::Result<String> {
        let now = std::time::Instant::now();
        let (ops, avg_ops, cur_ops) =
            ops_rates(self.progress, self.last_ops, self.last_update, now);
        let bytes = self.progress.bytes_copied.get();
        let total_secs = self.progress.get_duration().as_secs_f64();
        let curr_secs = (now - self.last_update).as_secs_f64();
        let (avg_bytes, cur_bytes) = bytes_rates(bytes, self.last_bytes, total_secs, curr_secs);
        self.last_ops = ops.finished;
        self.last_bytes = bytes;
        self.last_update = now;
        Ok(format!(
            "---------------------\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            -----------------------\n\
            GENERATED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:       {:>10}\n\
            files:       {:>10}\n\
            directories: {:>10}",
            ops.started - ops.finished,
            avg_ops,
            cur_ops,
            avg_bytes,
            cur_bytes,
            bytesize::ByteSize(bytes),
            self.progress.files_copied.get(),
            self.progress.directories_created.get(),
        ))
    }
}

/// Construct the tool-specific printer for the given [`LocalProgressKind`],
/// borrowing the global [`Progress`] for its lifetime.
#[must_use]
pub fn make_local_printer<'a>(
    kind: LocalProgressKind,
    progress: &'a Progress,
) -> Box<dyn LocalProgressReport + 'a> {
    match kind {
        LocalProgressKind::Copy => Box::new(CopyProgressPrinter::new(progress)),
        LocalProgressKind::Remove => Box::new(RemoveProgressPrinter::new(progress)),
        LocalProgressKind::Link => Box::new(LinkProgressPrinter::new(progress)),
        LocalProgressKind::Compare => Box::new(CompareProgressPrinter::new(progress)),
        LocalProgressKind::Filegen => Box::new(FilegenProgressPrinter::new(progress)),
        LocalProgressKind::Modify => Box::new(ModifyProgressPrinter::new(progress)),
    }
}

/// Stateful progress printer for remote copy runs with separate source and destination daemons.
#[expect(
    missing_copy_implementations,
    reason = "RcpdProgressPrinter is a stateful progress tracker whose implicit copies would duplicate delta state"
)]
#[derive(Debug)]
pub struct RcpdProgressPrinter {
    start_time: std::time::Instant,
    last_source_ops: u64,
    last_source_bytes: u64,
    last_source_files: u64,
    last_dest_ops: u64,
    last_dest_bytes: u64,
    last_update: std::time::Instant,
}

impl RcpdProgressPrinter {
    /// Creates a new remote progress printer initialized at the current instant.
    #[must_use]
    pub fn new() -> Self {
        let now = std::time::Instant::now();
        Self {
            start_time: now,
            last_source_ops: 0,
            last_source_bytes: 0,
            last_source_files: 0,
            last_dest_ops: 0,
            last_dest_bytes: 0,
            last_update: now,
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "progress rate display tolerates f64 mantissa rounding on u64 counters"
    )]
    fn calculate_current_rate(current: u64, last: u64, duration_secs: f64) -> f64 {
        if duration_secs > 0.0 {
            (current - last) as f64 / duration_secs
        } else {
            0.0
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "progress rate display tolerates f64 mantissa rounding on u64 counters"
    )]
    fn calculate_average_rate(total: u64, total_duration_secs: f64) -> f64 {
        if total_duration_secs > 0.0 {
            total as f64 / total_duration_secs
        } else {
            0.0
        }
    }

    fn compute_rates(
        &mut self,
        source_progress: &SerializableProgress,
        dest_progress: &SerializableProgress,
    ) -> RcpdRates {
        let time_now = std::time::Instant::now();
        let total_duration_secs = (time_now - self.start_time).as_secs_f64();
        let curr_duration_secs = (time_now - self.last_update).as_secs_f64();
        let rates = RcpdRates {
            source_ops_curr: Self::calculate_current_rate(
                source_progress.ops_finished,
                self.last_source_ops,
                curr_duration_secs,
            ),
            source_bytes_curr: Self::calculate_current_rate(
                source_progress.bytes_copied,
                self.last_source_bytes,
                curr_duration_secs,
            ),
            source_files_curr: Self::calculate_current_rate(
                source_progress.files_copied,
                self.last_source_files,
                curr_duration_secs,
            ),
            source_ops_avg: Self::calculate_average_rate(
                source_progress.ops_finished,
                total_duration_secs,
            ),
            source_bytes_avg: Self::calculate_average_rate(
                source_progress.bytes_copied,
                total_duration_secs,
            ),
            source_files_avg: Self::calculate_average_rate(
                source_progress.files_copied,
                total_duration_secs,
            ),
            dest_ops_curr: Self::calculate_current_rate(
                dest_progress.ops_finished,
                self.last_dest_ops,
                curr_duration_secs,
            ),
            dest_bytes_curr: Self::calculate_current_rate(
                dest_progress.bytes_copied,
                self.last_dest_bytes,
                curr_duration_secs,
            ),
            dest_ops_avg: Self::calculate_average_rate(
                dest_progress.ops_finished,
                total_duration_secs,
            ),
            dest_bytes_avg: Self::calculate_average_rate(
                dest_progress.bytes_copied,
                total_duration_secs,
            ),
        };
        // update last values
        self.last_source_ops = source_progress.ops_finished;
        self.last_source_bytes = source_progress.bytes_copied;
        self.last_source_files = source_progress.files_copied;
        self.last_dest_ops = dest_progress.ops_finished;
        self.last_dest_bytes = dest_progress.bytes_copied;
        self.last_update = time_now;
        rates
    }

    /// Renders a combined source and destination progress block and updates stored rate baselines.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `anyhow::Result` to match [`LocalProgressReport::print`].
    pub fn print(
        &mut self,
        source_progress: &SerializableProgress,
        dest_progress: &SerializableProgress,
    ) -> anyhow::Result<String> {
        let rates = self.compute_rates(source_progress, dest_progress);
        Ok(format!(
            "==== SOURCE =======\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            ---------------------\n\
            COPIED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:   {:>10}\n\
            files:       {:>10}\n\
            ---------------------\n\
            FILES:\n\
            average: {:>10.2} files/s\n\
            current: {:>10.2} files/s\n\
            ---------------------\n\
            SKIPPED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            specials:    {:>10}\n\
            ==== DESTINATION ====\n\
            OPS:\n\
            pending: {:>10}\n\
            average: {:>10.2} items/s\n\
            current: {:>10.2} items/s\n\
            ---------------------\n\
            COPIED:\n\
            average: {:>10}/s\n\
            current: {:>10}/s\n\
            bytes:   {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            hard-links:  {:>10}\n\
            ---------------------\n\
            UNCHANGED:\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}\n\
            hard-links:  {:>10}\n\
            ---------------------\n\
            REMOVED:\n\
            bytes:       {:>10}\n\
            files:       {:>10}\n\
            symlinks:    {:>10}\n\
            directories: {:>10}",
            // source section
            source_progress
                .ops_started
                .saturating_sub(source_progress.ops_finished), // pending
            rates.source_ops_avg,
            rates.source_ops_curr,
            rate_to_bytesize(rates.source_bytes_avg),
            rate_to_bytesize(rates.source_bytes_curr),
            bytesize::ByteSize(source_progress.bytes_copied),
            source_progress.files_copied,
            rates.source_files_avg,
            rates.source_files_curr,
            // source skipped
            source_progress.files_skipped,
            source_progress.symlinks_skipped,
            source_progress.directories_skipped,
            source_progress.specials_skipped,
            // destination section
            dest_progress
                .ops_started
                .saturating_sub(dest_progress.ops_finished), // pending
            rates.dest_ops_avg,
            rates.dest_ops_curr,
            rate_to_bytesize(rates.dest_bytes_avg),
            rate_to_bytesize(rates.dest_bytes_curr),
            bytesize::ByteSize(dest_progress.bytes_copied),
            // destination detailed stats
            dest_progress.files_copied,
            dest_progress.symlinks_created,
            dest_progress.directories_created,
            dest_progress.hard_links_created,
            // unchanged
            dest_progress.files_unchanged,
            dest_progress.symlinks_unchanged,
            dest_progress.directories_unchanged,
            dest_progress.hard_links_unchanged,
            // removed
            bytesize::ByteSize(dest_progress.bytes_removed),
            dest_progress.files_removed,
            dest_progress.symlinks_removed,
            dest_progress.directories_removed,
        ))
    }
}

struct RcpdRates {
    source_ops_curr: f64,
    source_bytes_curr: f64,
    source_files_curr: f64,
    source_ops_avg: f64,
    source_bytes_avg: f64,
    source_files_avg: f64,
    dest_ops_curr: f64,
    dest_bytes_curr: f64,
    dest_ops_avg: f64,
    dest_bytes_avg: f64,
}

impl Default for RcpdProgressPrinter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_tracing::TracingMessage;
    use anyhow::Result;

    #[test]
    fn progress_reporter_stops_if_shutdown_precedes_its_first_wait() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            crate::report_periodically(
                &std::sync::Mutex::new(true),
                &std::sync::Condvar::new(),
                std::time::Duration::from_mins(1),
                || true,
            );
            let _ = tx.send(());
        });
        rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn json_progress_timestamps_and_consumes_the_latest_destination_frame() {
        use crate::RcpdType::{Destination, Source};
        let clock_ns = || {
            let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
            std::time::Duration::try_from(now).unwrap().as_nanos()
        };
        let counters = |files_copied| SerializableProgress {
            files_copied,
            hard_links_created: 2,
            ..Default::default()
        };
        let mut remote = RemoteProgress::default();
        remote.record(Source, counters(71));
        assert!(remote.take_snapshot().new_destination.is_none());
        remote.record(Destination, counters(3));
        let before = clock_ns();
        remote.record(Destination, counters(5));
        let after = clock_ns();
        remote.record(Source, counters(90));
        let frame = remote.take_snapshot().new_destination.unwrap();
        assert_eq!((frame.files_copied, frame.hard_links_created), (5, 2));
        assert!((before..=after).contains(&u128::from(frame.monotonic_ns)));
        assert!(remote.take_snapshot().new_destination.is_none());
        remote.record(Destination, counters(5));
        assert!(remote.take_snapshot().new_destination.is_some());
    }

    #[test]
    fn basic_counting() {
        let tls_counter = TlsCounter::new();
        for _ in 0..10 {
            tls_counter.inc();
        }
        assert!(tls_counter.get() == 10);
    }

    #[test]
    fn threaded_counting() {
        let tls_counter = TlsCounter::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..10 {
                handles.push(scope.spawn(|| {
                    for _ in 0..100 {
                        tls_counter.inc();
                    }
                }));
            }
        });
        assert!(tls_counter.get() == 1000);
    }

    #[test]
    fn basic_guard() {
        let tls_progress = ProgressCounter::new();
        let _guard = tls_progress.guard();
    }

    #[test]
    fn test_serializable_progress() {
        let progress = Progress::new();

        // Add some test data
        progress.files_copied.inc();
        progress.bytes_copied.add(1024);
        progress.directories_created.add(2);

        // Test conversion to serializable format
        let serializable = SerializableProgress::from(&progress);
        assert_eq!(serializable.files_copied, 1);
        assert_eq!(serializable.bytes_copied, 1024);
        assert_eq!(serializable.directories_created, 2);

        // Test that we can create a TracingMessage with progress
        assert!(matches!(
            TracingMessage::Progress(serializable),
            TracingMessage::Progress(p) if p.files_copied == 1
        ));
    }

    #[test]
    fn serializable_progress_never_reports_more_finished_than_started() {
        let progress = Progress::new();
        progress.ops.finished.inc();

        let serializable = SerializableProgress::from(&progress);

        assert_eq!(serializable.ops_started, 1);
        assert_eq!(serializable.ops_finished, 1);
    }

    #[test]
    fn test_rcpd_progress_printer() -> Result<()> {
        let mut printer = RcpdProgressPrinter::new();

        // Create test progress data
        let source_progress = SerializableProgress {
            ops_started: 100,
            ops_finished: 80,
            bytes_copied: 1024,
            files_copied: 5,
            files_skipped: 3,
            symlinks_skipped: 1,
            directories_skipped: 2,
            ..Default::default()
        };

        let dest_progress = SerializableProgress {
            ops_started: 80,
            ops_finished: 70,
            bytes_copied: 1024,
            files_copied: 8,
            symlinks_created: 2,
            directories_created: 1,
            ..Default::default()
        };

        // Test that print returns a formatted string
        let output = printer.print(&source_progress, &dest_progress)?;
        assert!(output.contains("SOURCE"));
        assert!(output.contains("DESTINATION"));
        assert!(output.contains("OPS:"));
        assert!(output.contains("pending:"));
        assert!(output.contains("20")); // source pending ops (100-80)
        assert!(output.contains("10")); // dest pending ops (80-70)
        let mut sections = output.split("==== DESTINATION ====");
        let source_section = sections.next().unwrap();
        let dest_section = sections.next().unwrap_or("");
        let source_files_line = source_section
            .lines()
            .find(|line| line.trim_start().starts_with("files:"))
            .expect("source files line missing");
        assert!(source_files_line.trim_start().ends_with('5'));
        assert!(!source_files_line.contains('.'));
        let dest_files_line = dest_section
            .lines()
            .find(|line| line.trim_start().starts_with("files:"))
            .expect("dest files line missing");
        assert!(dest_files_line.trim_start().ends_with('8'));
        assert!(!dest_files_line.contains('.'));
        // verify SKIPPED section appears in source
        assert!(source_section.contains("SKIPPED:"));
        let skipped_section = source_section
            .split("SKIPPED:")
            .nth(1)
            .expect("SKIPPED section missing in source");
        let skipped_lines: Vec<&str> = skipped_section.lines().collect();
        let skipped_files_line = skipped_lines
            .iter()
            .find(|line| line.trim_start().starts_with("files:"))
            .expect("skipped files line missing");
        assert!(skipped_files_line.trim_start().ends_with('3'));
        let skipped_symlinks_line = skipped_lines
            .iter()
            .find(|line| line.trim_start().starts_with("symlinks:"))
            .expect("skipped symlinks line missing");
        assert!(skipped_symlinks_line.trim_start().ends_with('1'));
        let skipped_dirs_line = skipped_lines
            .iter()
            .find(|line| line.trim_start().starts_with("directories:"))
            .expect("skipped directories line missing");
        assert!(skipped_dirs_line.trim_start().ends_with('2'));

        Ok(())
    }

    #[test]
    fn rcpd_progress_printer_treats_inverted_counts_as_no_pending_work() -> Result<()> {
        let mut printer = RcpdProgressPrinter::new();
        let source_progress = SerializableProgress {
            ops_started: 2,
            ops_finished: 3,
            ..Default::default()
        };
        let dest_progress = SerializableProgress {
            ops_started: 4,
            ops_finished: 5,
            ..Default::default()
        };

        let output = printer.print(&source_progress, &dest_progress)?;
        let pending: Vec<_> = output
            .lines()
            .filter_map(|line| line.trim().strip_prefix("pending:"))
            .map(str::trim)
            .collect();

        assert_eq!(pending, vec!["0", "0"]);
        Ok(())
    }

    #[test]
    fn interleaved_counter_access() {
        // test that interleaved access to multiple counters works correctly
        // (this was problematic with the old single-slot cache design)
        let counter_a = TlsCounter::new();
        let counter_b = TlsCounter::new();
        let counter_c = TlsCounter::new();
        for i in 0..100 {
            counter_a.add(1);
            counter_b.add(2);
            counter_c.add(3);
            // verify intermediate values are correct
            if i % 10 == 0 {
                assert_eq!(counter_a.get(), i + 1);
                assert_eq!(counter_b.get(), (i + 1) * 2);
                assert_eq!(counter_c.get(), (i + 1) * 3);
            }
        }
        // verify final counts
        assert_eq!(counter_a.get(), 100);
        assert_eq!(counter_b.get(), 200);
        assert_eq!(counter_c.get(), 300);
    }

    #[test]
    fn concurrent_multi_counter_access() {
        const THREADS: usize = 4;
        const ITERATIONS: u64 = 1000;
        // test concurrent access with multiple threads each using multiple counters
        let counter_a = std::sync::Arc::new(TlsCounter::new());
        let counter_b = std::sync::Arc::new(TlsCounter::new());
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let ca = counter_a.clone();
                let cb = counter_b.clone();
                std::thread::spawn(move || {
                    for _ in 0..ITERATIONS {
                        ca.add(1);
                        cb.add(2);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        // verify totals are correct (no lost increments)
        assert_eq!(counter_a.get(), THREADS as u64 * ITERATIONS);
        assert_eq!(counter_b.get(), THREADS as u64 * ITERATIONS * 2);
    }

    #[test]
    fn repeated_counter_access() {
        // test that repeated access to the same counter works correctly
        let counter = TlsCounter::new();
        for i in 1..=1000 {
            counter.add(1);
            assert_eq!(counter.get(), i);
        }
    }

    #[test]
    fn sharding_distributes_across_threads() {
        const THREADS: usize = 16;
        const ITERATIONS: u64 = 100;
        // test that different threads get assigned to different shards
        // and that all increments are correctly counted
        let counter = std::sync::Arc::new(TlsCounter::new());
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let c = counter.clone();
                std::thread::spawn(move || {
                    for _ in 0..ITERATIONS {
                        c.inc();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(counter.get(), THREADS as u64 * ITERATIONS);
    }

    #[test]
    fn sharding_handles_more_threads_than_shards() {
        const THREADS: usize = 128; // 2x NUM_SHARDS to force wrap-around
        const ITERATIONS: u64 = 100;
        // test that shard assignment wraps correctly when threads > NUM_SHARDS
        let counter = std::sync::Arc::new(TlsCounter::new());
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let c = counter.clone();
                std::thread::spawn(move || {
                    for _ in 0..ITERATIONS {
                        c.inc();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(counter.get(), THREADS as u64 * ITERATIONS);
    }

    #[test]
    fn counter_independence() {
        // test that multiple counters are completely independent
        let counters: Vec<_> = (0..10).map(|_| TlsCounter::new()).collect();
        for (i, counter) in counters.iter().enumerate() {
            counter.add((i + 1) as u64 * 100);
        }
        for (i, counter) in counters.iter().enumerate() {
            assert_eq!(counter.get(), (i + 1) as u64 * 100);
        }
    }

    #[test]
    fn copy_printer_omits_hard_links() -> Result<()> {
        let progress = Progress::new();
        let mut printer = CopyProgressPrinter::new(&progress);
        let output = printer.print()?;
        assert!(output.contains("COPIED:"));
        assert!(output.contains("UNCHANGED:"));
        assert!(output.contains("REMOVED:"));
        assert!(output.contains("SKIPPED:"));
        assert!(!output.contains("hard-links"));
        Ok(())
    }

    #[test]
    fn remove_printer_hides_copy_and_unchanged() -> Result<()> {
        let progress = Progress::new();
        let mut printer = RemoveProgressPrinter::new(&progress);
        let output = printer.print()?;
        assert!(output.contains("REMOVED:"));
        assert!(output.contains("SKIPPED:"));
        assert!(!output.contains("COPIED:"));
        assert!(!output.contains("UNCHANGED:"));
        assert!(!output.contains("hard-links"));
        assert!(!output.contains("specials:"));
        Ok(())
    }

    #[test]
    fn link_printer_shows_hard_links() -> Result<()> {
        let progress = Progress::new();
        let mut printer = LinkProgressPrinter::new(&progress);
        let output = printer.print()?;
        assert!(output.contains("LINKED / COPIED:"));
        assert!(output.contains("UNCHANGED:"));
        assert!(output.contains("REMOVED:"));
        assert!(output.contains("SKIPPED:"));
        assert!(output.contains("hard-links"));
        Ok(())
    }

    #[test]
    fn compare_printer_only_shows_ops() -> Result<()> {
        let progress = Progress::new();
        let mut printer = CompareProgressPrinter::new(&progress);
        let output = printer.print()?;
        assert!(output.contains("OPS:"));
        assert!(!output.contains("COPIED:"));
        assert!(!output.contains("UNCHANGED:"));
        assert!(!output.contains("REMOVED:"));
        assert!(!output.contains("SKIPPED:"));
        assert!(!output.contains("GENERATED:"));
        Ok(())
    }

    #[test]
    fn filegen_printer_shows_generated() -> Result<()> {
        let progress = Progress::new();
        let mut printer = FilegenProgressPrinter::new(&progress);
        let output = printer.print()?;
        assert!(output.contains("OPS:"));
        assert!(output.contains("GENERATED:"));
        assert!(!output.contains("COPIED:"));
        assert!(!output.contains("UNCHANGED:"));
        assert!(!output.contains("REMOVED:"));
        assert!(!output.contains("SKIPPED:"));
        assert!(!output.contains("symlinks:"));
        Ok(())
    }

    #[test]
    fn modify_printer_renders_changed_section() {
        let progress = Progress::new();
        progress.files_changed.inc();
        progress.directories_unchanged.inc();
        let mut printer = ModifyProgressPrinter::new(&progress);
        let out = printer.print().unwrap();
        assert!(out.contains("CHANGED:"));
        assert!(out.contains("UNCHANGED:"));
        assert!(out.contains("SKIPPED:"));
    }
}
