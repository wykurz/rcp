//! Recursive directory and file comparison operations (metadata and optional content).

use anyhow::{Context, Result};
use async_recursion::async_recursion;
use enum_map::{Enum, EnumMap};
use tokio::io::AsyncWriteExt;
use tracing::instrument;

use crate::copy::is_file_type_same;
use crate::filecmp;
use crate::progress;

/// Outcome of comparing a single source/destination pair.
#[derive(Copy, Clone, Debug, Enum)]
pub enum CompareResult {
    /// Source and destination match on all configured comparison attributes.
    Same,
    /// Both entries exist but differ in type, metadata, or content.
    Different,
    /// Entry is missing in source but present in destination.
    SrcMissing,
    /// Entry is present in source but missing in destination.
    DstMissing,
}

/// Filesystem object category used to index comparison settings and mismatch summaries.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Enum)]
pub enum ObjType {
    /// Regular file.
    File,
    /// Directory.
    Dir,
    /// Symbolic link.
    Symlink,
    /// Any other entry type (sockets, block devices, character devices, FIFOs, etc.).
    Other,
}

/// Per-[`ObjType`] metadata and content comparison flags.
pub type ObjSettings = EnumMap<ObjType, filecmp::MetadataCmpSettings>;

/// Configuration for a [`cmp`] traversal.
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat comparison CLI settings struct"
)]
#[derive(Debug, Clone, Default)]
pub struct Settings {
    /// Per-object-type metadata and content comparison settings.
    pub compare: ObjSettings,
    /// Stop traversing and return on the first I/O or traversal error.
    pub fail_early: bool,
    /// Stop traversing as soon as any difference or missing entry is found.
    pub exit_early: bool,
    /// Recurse into missing directories to report and count every missing descendant.
    pub expand_missing: bool,
    /// When true, perform a one-way subset check (`src` ⊆ `dst`): skip scanning `dst` for
    /// destination-only entries (`SrcMissing`).
    pub is_subset: bool,
    /// Optional include/exclude glob filter selecting which entries to compare.
    pub filter: Option<crate::filter::FilterSettings>,
    /// Chunk size used to calculate IOPS tokens for content comparison reads (`0` disables).
    pub chunk_size: u64,
}

/// Counts of comparison outcomes keyed by [`ObjType`] and [`CompareResult`].
pub type Mismatch = EnumMap<ObjType, EnumMap<CompareResult, u64>>;

/// Count of skipped items per object type
pub type Skipped = EnumMap<ObjType, u64>;

fn compare_result_name(cr: CompareResult) -> &'static str {
    match cr {
        CompareResult::Same => "same",
        CompareResult::Different => "different",
        CompareResult::SrcMissing => "src_missing",
        CompareResult::DstMissing => "dst_missing",
    }
}

fn obj_type_name(ot: ObjType) -> &'static str {
    match ot {
        ObjType::File => "file",
        ObjType::Dir => "dir",
        ObjType::Symlink => "symlink",
        ObjType::Other => "other",
    }
}

/// Encodes a path as a JSON-safe string that is round-trippable for arbitrary
/// Unix paths. Literal backslashes are escaped as `\\`, and non-UTF-8 bytes
/// are escaped as `\xHH`. To decode, first parse the JSON string, then scan
/// left-to-right: `\\` → literal `\`, `\xHH` → raw byte, all other characters
/// are literal UTF-8.
fn path_to_json_string(path: &std::path::Path) -> String {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let mut out = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        for c in chunk.valid().chars() {
            if c == '\\' {
                out.push_str("\\\\");
            } else {
                out.push(c);
            }
        }
        for &b in chunk.invalid() {
            use std::fmt::Write;
            write!(out, "\\x{b:02x}").unwrap();
        }
    }
    out
}

/// Aggregate counts and compared byte totals returned by [`cmp`].
#[expect(
    missing_copy_implementations,
    reason = "Summary contains nested EnumMaps and is too large for implicit bitwise copies"
)]
#[derive(Debug, Default)]
pub struct Summary {
    /// Counts of entries by [`ObjType`] and [`CompareResult`].
    pub mismatch: Mismatch,
    /// Counts of entries skipped by filters, keyed by [`ObjType`].
    pub skipped: Skipped,
    /// Total size of regular files compared on the source side, in bytes.
    pub src_bytes: u64,
    /// Total size of regular files compared on the destination side, in bytes.
    pub dst_bytes: u64,
}

impl Summary {
    /// Returns whether any compared object differed or was missing on either side.
    #[must_use]
    pub fn has_differences(&self) -> bool {
        self.mismatch.iter().any(|(_, counts)| {
            counts[CompareResult::Different] > 0
                || counts[CompareResult::SrcMissing] > 0
                || counts[CompareResult::DstMissing] > 0
        })
    }
}

impl std::ops::AddAssign for Summary {
    fn add_assign(&mut self, other: Self) {
        for (obj_type, &cmp_res_map) in &other.mismatch {
            for (cmp_res, &count) in &cmp_res_map {
                self.mismatch[obj_type][cmp_res] += count;
            }
        }
        for (obj_type, &count) in &other.skipped {
            self.skipped[obj_type] += count;
        }
        self.src_bytes += other.src_bytes;
        self.dst_bytes += other.dst_bytes;
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "src size (compared): {}",
            bytesize::ByteSize(self.src_bytes)
        )?;
        writeln!(
            f,
            "dst size (compared): {}",
            bytesize::ByteSize(self.dst_bytes)
        )?;
        for (obj_type, &cmp_res_map) in &self.mismatch {
            for (cmp_res, &count) in &cmp_res_map {
                writeln!(f, "{obj_type:?} {cmp_res:?}: {count}")?;
            }
        }
        for (obj_type, &count) in &self.skipped {
            if count > 0 {
                writeln!(f, "{obj_type:?} Skipped: {count}")?;
            }
        }
        Ok(())
    }
}

/// The JSON shape of a comparison: byte totals, and counts keyed by object type and result.
/// Types with nothing skipped are left out of `skipped`.
impl serde::Serialize for Summary {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut mismatch = serde_json::Map::new();
        for (obj_type, &cmp_res_map) in &self.mismatch {
            let mut counts = serde_json::Map::new();
            for (cmp_res, &count) in &cmp_res_map {
                counts.insert(
                    compare_result_name(cmp_res).to_string(),
                    serde_json::Value::Number(count.into()),
                );
            }
            mismatch.insert(
                obj_type_name(obj_type).to_string(),
                serde_json::Value::Object(counts),
            );
        }
        let mut skipped = serde_json::Map::new();
        for (obj_type, &count) in &self.skipped {
            if count > 0 {
                skipped.insert(
                    obj_type_name(obj_type).to_string(),
                    serde_json::Value::Number(count.into()),
                );
            }
        }
        let mut map = serializer.serialize_map(Some(4))?;
        map.serialize_entry("src_bytes", &self.src_bytes)?;
        map.serialize_entry("dst_bytes", &self.dst_bytes)?;
        map.serialize_entry("mismatch", &mismatch)?;
        map.serialize_entry("skipped", &skipped)?;
        map.end()
    }
}

/// Buffered asynchronous writer for comparison difference records (text or JSON Lines).
#[derive(Clone)]
pub struct LogWriter {
    file: Option<std::sync::Arc<tokio::sync::Mutex<Option<tokio::io::BufWriter<tokio::fs::File>>>>>,
    stdout: Option<std::sync::Arc<tokio::sync::Mutex<tokio::io::BufWriter<tokio::io::Stdout>>>>,
    format: crate::OutputFormat,
}

impl std::fmt::Debug for LogWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogWriter")
            .field("file", &self.file.is_some())
            .field("stdout", &self.stdout.is_some())
            .field("format", &self.format)
            .finish()
    }
}

impl LogWriter {
    /// Creates a new [`LogWriter`].
    ///
    /// If `log_path_opt` is provided, output goes to that file.
    /// Otherwise, if `use_stdout` is true, output goes to stdout.
    /// If both are false/None, no output is produced.
    ///
    /// # Errors
    ///
    /// Returns an error if `log_path_opt` is `Some` and creating the new log file fails (for
    /// example, if the file already exists or the parent directory is unwritable).
    pub async fn new(
        log_path_opt: Option<&std::path::Path>,
        use_stdout: bool,
        format: crate::OutputFormat,
    ) -> Result<Self> {
        if let Some(log_path) = log_path_opt {
            let log_file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(log_path)
                .await
                .with_context(|| format!("Failed to open log file: {log_path:?}"))?;
            let log = std::sync::Arc::new(tokio::sync::Mutex::new(Some(
                tokio::io::BufWriter::new(log_file),
            )));
            Ok(Self {
                file: Some(log),
                stdout: None,
                format,
            })
        } else if use_stdout {
            Ok(Self {
                file: None,
                stdout: Some(std::sync::Arc::new(tokio::sync::Mutex::new(
                    tokio::io::BufWriter::new(tokio::io::stdout()),
                ))),
                format,
            })
        } else {
            Ok(Self {
                file: None,
                stdout: None,
                format,
            })
        }
    }
    /// Creates a silent [`LogWriter`] that produces no output, using the default format.
    ///
    /// Convenience constructor primarily for tests.
    ///
    /// # Errors
    ///
    /// Infallible in practice; returns `Result` to mirror [`Self::new`].
    pub async fn silent() -> Result<Self> {
        Self::new(None, false, crate::OutputFormat::default()).await
    }

    /// Formats and writes a single mismatch record to the configured log destination.
    ///
    /// # Errors
    ///
    /// Returns an error if the log file was already closed or if writing to the log file or
    /// stdout fails.
    pub async fn log_mismatch(
        &self,
        cmp_result: CompareResult,
        src_obj_type: Option<ObjType>,
        src: &std::path::Path,
        dst_obj_type: Option<ObjType>,
        dst: &std::path::Path,
    ) -> Result<()> {
        let msg = match self.format {
            crate::OutputFormat::Text => {
                format!(
                    "[{cmp_result:?}]\n\t[{src_obj_type:?}]\t{src:?}\n\t[{dst_obj_type:?}]\t{dst:?}\n"
                )
            }
            crate::OutputFormat::Json => {
                let src_type_val = match src_obj_type {
                    Some(ot) => serde_json::Value::String(obj_type_name(ot).to_string()),
                    None => serde_json::Value::Null,
                };
                let dst_type_val = match dst_obj_type {
                    Some(ot) => serde_json::Value::String(obj_type_name(ot).to_string()),
                    None => serde_json::Value::Null,
                };
                let obj = serde_json::json!({
                    "result": compare_result_name(cmp_result),
                    "src_type": src_type_val,
                    "src": path_to_json_string(src),
                    "dst_type": dst_type_val,
                    "dst": path_to_json_string(dst),
                });
                format!("{obj}\n")
            }
        };
        self.write(&msg).await
    }

    async fn write(&self, msg: &str) -> Result<()> {
        if let Some(log) = &self.file {
            let mut guard = log.lock().await;
            let writer = guard
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("log file already closed"))?;
            writer
                .write_all(msg.as_bytes())
                .await
                .context("Failed to write to log file")?;
        }
        if let Some(stdout) = &self.stdout {
            let mut stdout = stdout.lock().await;
            stdout
                .write_all(msg.as_bytes())
                .await
                .context("Failed to write to stdout")?;
        }
        Ok(())
    }

    /// Flush buffered output and explicitly check `close(2)` on any log file descriptor.
    ///
    /// # Errors
    ///
    /// Returns an error if flushing the log file or stdout fails, if closing the log file
    /// descriptor returns an OS error, or if the blocking close task panics.
    pub async fn finish(self) -> Result<()> {
        if let Some(log) = self.file {
            let writer = {
                let mut guard = log.lock().await;
                guard.take()
            };
            if let Some(mut writer) = writer {
                let flush_result = writer.flush().await;
                let file = writer.into_inner().into_std().await;
                let close_result =
                    tokio::task::spawn_blocking(move || crate::safedir::close_fd(file.into()))
                        .await
                        .context("Failed joining log file close task")?;
                match (flush_result, close_result) {
                    (Ok(()), Ok(())) => {}
                    (Err(flush_err), Ok(())) => {
                        return Err(
                            anyhow::Error::new(flush_err).context("Failed to flush log file")
                        );
                    }
                    (Ok(()), Err(close_err)) => {
                        return Err(
                            anyhow::Error::new(close_err).context("Failed to close log file")
                        );
                    }
                    (Err(flush_err), Err(close_err)) => {
                        return Err(anyhow::Error::new(close_err).context(format!(
                            "Failed to close log file after flush error ({flush_err})"
                        )));
                    }
                }
            }
        }
        if let Some(stdout) = self.stdout {
            let mut stdout = stdout.lock().await;
            stdout.flush().await.context("Failed to flush stdout")?;
        }
        Ok(())
    }
}

fn obj_type(metadata: &std::fs::Metadata) -> ObjType {
    if metadata.is_file() {
        ObjType::File
    } else if metadata.is_dir() {
        ObjType::Dir
    } else if metadata.is_symlink() {
        ObjType::Symlink
    } else {
        // sockets, block devices, character devices, FIFOs, etc.
        ObjType::Other
    }
}

struct ChildComparisons<L> {
    tasks: tokio::task::JoinSet<Result<Summary>>,
    errors: crate::error_collector::ErrorCollector,
    fail_early: bool,
    log_error: L,
}

impl<L: Fn(&anyhow::Error)> ChildComparisons<L> {
    fn new(fail_early: bool, log_error: L) -> Self {
        Self {
            tasks: tokio::task::JoinSet::new(),
            errors: crate::error_collector::ErrorCollector::default(),
            fail_early,
            log_error,
        }
    }

    fn add_result(&self, summary: &mut Summary, child: Result<Summary>) -> Result<()> {
        match child {
            Ok(child) => *summary += child,
            Err(error) if self.fail_early => return Err(error),
            Err(error) => self.errors.push(error),
        }
        Ok(())
    }

    /// A finished leaf has released its admission permit, but the task still owns its summary
    /// until joined. Reclaim those results while directory enumeration continues.
    fn drain_ready(&mut self, summary: &mut Summary) -> Result<()> {
        while let Some(child) = self.tasks.try_join_next() {
            self.add_result(summary, child?.inspect_err(&self.log_error))?;
        }
        Ok(())
    }

    async fn finish(mut self, mut summary: Summary) -> Result<Summary> {
        while let Some(child) = self.tasks.join_next().await {
            self.add_result(&mut summary, child?.inspect_err(&self.log_error))?;
        }
        match self.errors.into_error() {
            Some(error) => Err(error),
            None => Ok(summary),
        }
    }
}

/// Public entry point for compare operations.
///
/// Internally delegates to `cmp_internal` with `source_root`/`dest_root` tracking for proper
/// filter matching.
///
/// # Errors
///
/// Returns an error if reading metadata, traversing directories, comparing file contents, or
/// logging mismatches fails.
#[instrument(skip(prog_track))]
pub async fn cmp(
    prog_track: &'static progress::Progress,
    src: &std::path::Path,
    dst: &std::path::Path,
    log: &LogWriter,
    settings: &Settings,
) -> Result<Summary> {
    cmp_internal(prog_track, src, dst, src, dst, log, settings, None).await
}

fn filter_excludes_entry(
    filter: &crate::filter::FilterSettings,
    relative_path: &std::path::Path,
    entry_file_type: Option<std::fs::FileType>,
    summary: &mut Summary,
) -> bool {
    let is_dir = entry_file_type.is_some_and(|ft| ft.is_dir());
    if matches!(
        filter.should_include(relative_path, is_dir),
        crate::filter::FilterResult::Included
    ) {
        return false;
    }
    let entry_obj_type = if is_dir {
        ObjType::Dir
    } else if entry_file_type.is_some_and(|ft| ft.is_symlink()) {
        ObjType::Symlink
    } else {
        ObjType::File
    };
    summary.skipped[entry_obj_type] += 1;
    true
}

async fn log_missing_entry(
    log: &LogWriter,
    result: CompareResult,
    existing_obj_type: ObjType,
    existing_path: &std::path::Path,
    mirror_path: &std::path::Path,
) -> Result<()> {
    match result {
        CompareResult::DstMissing => {
            log.log_mismatch(
                result,
                Some(existing_obj_type),
                existing_path,
                None,
                mirror_path,
            )
            .await?;
        }
        CompareResult::SrcMissing => {
            log.log_mismatch(
                result,
                None,
                mirror_path,
                Some(existing_obj_type),
                existing_path,
            )
            .await?;
        }
        CompareResult::Same | CompareResult::Different => {}
    }
    Ok(())
}

/// Recursively walks a directory tree on the existing side and records every entry as missing
/// on the other side.
#[instrument(skip(prog_track))]
#[async_recursion]
async fn expand_missing_tree(
    prog_track: &'static progress::Progress,
    existing_path: &std::path::Path,
    mirror_path: &std::path::Path,
    existing_root: &std::path::Path,
    result: CompareResult,
    log: &LogWriter,
    settings: &Settings,
) -> Result<Summary> {
    let _prog_guard = prog_track.ops.guard();
    // The side we probe against is fully determined by which tree is
    // missing: `DstMissing` means we're enumerating src, `SrcMissing`
    // means we're enumerating dst. `Same` / `Different` are never
    // passed in (the only two call sites pass the `*Missing` variants),
    // but be defensive and default to source.
    let side = match result {
        CompareResult::SrcMissing => congestion::Side::Destination,
        CompareResult::DstMissing | CompareResult::Same | CompareResult::Different => {
            congestion::Side::Source
        }
    };
    let metadata = crate::walk::run_metadata_probed(
        side,
        congestion::MetadataOp::Stat,
        tokio::fs::symlink_metadata(existing_path),
    )
    .await
    .with_context(|| format!("failed reading metadata from {:?}", &existing_path))?;
    let existing_obj_type = obj_type(&metadata);
    let mut summary = Summary::default();
    summary.mismatch[existing_obj_type][result] += 1;
    // track file sizes on the appropriate side
    if metadata.is_file() {
        match result {
            CompareResult::DstMissing => summary.src_bytes += metadata.len(),
            CompareResult::SrcMissing => summary.dst_bytes += metadata.len(),
            _ => {}
        }
    }
    log_missing_entry(log, result, existing_obj_type, existing_path, mirror_path).await?;
    if settings.exit_early || !metadata.is_dir() {
        return Ok(summary);
    }
    let mut entries = tokio::fs::read_dir(existing_path)
        .await
        .with_context(|| format!("cannot open directory {:?} for reading", &existing_path))?;
    let mut children = ChildComparisons::new(settings.fail_early, |error| {
        tracing::error!(
            "expand_missing_tree: {:?} failed with: {error:#}",
            existing_path
        );
    });
    loop {
        children.drain_ready(&mut summary)?;
        let Some((entry, entry_file_type)) =
            crate::walk::next_entry_probed(&mut entries, side, || {
                format!("failed traversing directory {:?}", &existing_path)
            })
            .await?
        else {
            break;
        };
        let entry_path = entry.path();
        let entry_name = entry_path.file_name().unwrap();
        // apply filter if configured
        if let Some(ref filter) = settings.filter {
            let relative_path = entry_path
                .strip_prefix(existing_root)
                .unwrap_or(&entry_path);
            if filter_excludes_entry(filter, relative_path, entry_file_type, &mut summary) {
                continue;
            }
        }
        let child_mirror = mirror_path.join(entry_name);
        let log = log.clone();
        let settings = settings.clone();
        let existing_root = existing_root.to_owned();
        // for positively-known leaf entries (file/symlink/special), acquire
        // the pending-meta permit BEFORE spawning so we don't create
        // unbounded tasks. We deliberately skip pre-acquire when
        // `entry_file_type` is None: the entry could actually be a directory,
        // and chained unknown-typed directories holding permits while
        // recursing would deadlock the pending-meta pool. Known directories
        // also skip pre-acquire. We use the pending-meta semaphore (not
        // OpenFile) because cmp retains no per-leaf data/classification fd; recursive `ReadDir`
        // descriptors remain outside leaf admission. Decoupling avoids contention with concurrent
        // copy paths that hold OpenFile permits
        let known_leaf = entry_file_type.is_some_and(|ft| !ft.is_dir());
        let pending_guard = if known_leaf {
            Some(throttle::pending_meta_permit().await)
        } else {
            None
        };
        children.tasks.spawn(async move {
            let _pending_guard = pending_guard;
            expand_missing_tree(
                prog_track,
                &entry_path,
                &child_mirror,
                &existing_root,
                result,
                &log,
                &settings,
            )
            .await
        });
    }
    drop(entries);
    children.finish(summary).await
}

/// Open a regular file without following a final symlink (`O_NOFOLLOW`) and without blocking on
/// FIFOs (`O_NONBLOCK` + `fstat` regular check).
fn open_regular_nofollow(path: &std::path::Path) -> std::io::Result<(std::fs::File, libc::stat)> {
    use nix::fcntl::{OFlag, open};
    use nix::sys::stat::{Mode, fstat};
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let fd = open(path, flags, Mode::empty()).map_err(std::io::Error::from)?;
    let st = fstat(&fd).map_err(std::io::Error::from)?;
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    Ok((std::fs::File::from(fd), st))
}

/// Leaf concurrency guard held by a spawned `cmp_internal` task.
///
/// Metadata-only leaf comparisons draw from `PendingMeta` (holding no data descriptors), while
/// regular-file `content` comparisons draw directly from `OpenFile` so `compare_file_contents`
/// never acquires `OpenFile` while holding `PendingMeta` (preserving the workspace's
/// `OpenFile -> PendingMeta` admission-pool ordering invariant).
enum LeafGuard {
    PendingMeta(
        #[expect(
            dead_code,
            reason = "guard is held for its Drop side-effect releasing the pending-meta permit"
        )]
        throttle::PendingMetaGuard,
    ),
    OpenFile(throttle::OpenFileGuard),
}

/// Compare two regular files byte-for-byte, short-circuiting on size mismatch, identical
/// `(dev, ino)`, or empty files without opening either descriptor.
async fn compare_file_contents(
    src: &std::path::Path,
    src_metadata: &std::fs::Metadata,
    dst: &std::path::Path,
    dst_metadata: &std::fs::Metadata,
    chunk_size: u64,
    leaf_guard: Option<LeafGuard>,
) -> Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    if src_metadata.len() != dst_metadata.len() {
        return Ok(false);
    }
    if src_metadata.dev() == dst_metadata.dev() && src_metadata.ino() == dst_metadata.ino() {
        return Ok(true);
    }
    if src_metadata.len() == 0 {
        return Ok(true);
    }
    // reuse a pre-acquired OpenFile guard; if a concurrent type swap left us holding a PendingMeta
    // guard, release PendingMeta BEFORE acquiring OpenFile to preserve pool ordering.
    let open_file_guard = match leaf_guard {
        Some(LeafGuard::OpenFile(guard)) => guard,
        other => {
            drop(other);
            throttle::open_file_permit().await
        }
    };
    throttle::get_file_iops_tokens(chunk_size, src_metadata.len()).await;
    let src_path = src.to_path_buf();
    let dst_path = dst.to_path_buf();
    let src_err_path = src_path.clone();
    let dst_err_path = dst_path.clone();
    let outcome: Result<bool> =
        crate::safedir::run_fd_admitted_blocking_with(&open_file_guard, move || {
            let (mut src_file, src_st) = match open_regular_nofollow(&src_path) {
                Ok(pair) => pair,
                Err(err) => {
                    return Ok(Err(anyhow::Error::new(err).context(format!(
                        "failed opening {src_path:?} for content comparison"
                    ))));
                }
            };
            let (mut dst_file, dst_st) = match open_regular_nofollow(&dst_path) {
                Ok(pair) => pair,
                Err(err) => {
                    drop(src_file);
                    return Ok(Err(anyhow::Error::new(err).context(format!(
                        "failed opening {dst_path:?} for content comparison"
                    ))));
                }
            };
            if src_st.st_dev == dst_st.st_dev && src_st.st_ino == dst_st.st_ino {
                drop(src_file);
                drop(dst_file);
                return Ok(Ok(true));
            }
            if src_st.st_size != dst_st.st_size {
                drop(src_file);
                drop(dst_file);
                return Ok(Ok(false));
            }
            let equal = filecmp::files_content_equal_sync(&mut src_file, &mut dst_file)
                .with_context(|| {
                    format!("failed comparing contents of {src_path:?} and {dst_path:?}")
                });
            // close both files on the blocking thread before returning
            drop(src_file);
            drop(dst_file);
            Ok(equal)
        })
        .await
        .with_context(|| {
            format!("failed comparing contents of {src_err_path:?} and {dst_err_path:?}")
        })?;
    drop(open_file_guard);
    outcome
}

/// Compare two symlinks' raw target strings without dereferencing either link.
async fn compare_symlink_targets(src: &std::path::Path, dst: &std::path::Path) -> Result<bool> {
    let src_target = crate::walk::run_metadata_probed(
        congestion::Side::Source,
        congestion::MetadataOp::ReadLink,
        tokio::fs::read_link(src),
    )
    .await
    .with_context(|| format!("failed reading symlink {src:?}"))?;
    let dst_target = crate::walk::run_metadata_probed(
        congestion::Side::Destination,
        congestion::MetadataOp::ReadLink,
        tokio::fs::read_link(dst),
    )
    .await
    .with_context(|| format!("failed reading symlink {dst:?}"))?;
    // compare raw OsStr bytes without PathBuf component normalization (`a/` != `a`, `a//b` != `a/b`)
    Ok(src_target.as_os_str() == dst_target.as_os_str())
}

struct CmpCtx<'a> {
    prog_track: &'static progress::Progress,
    source_root: &'a std::path::Path,
    dest_root: &'a std::path::Path,
    log: &'a LogWriter,
    settings: &'a Settings,
}

async fn fetch_dst_metadata(
    ctx: &CmpCtx<'_>,
    src: &std::path::Path,
    src_metadata: &std::fs::Metadata,
    src_obj_type: ObjType,
    dst: &std::path::Path,
    cmp_summary: &mut Summary,
) -> Result<Option<std::fs::Metadata>> {
    let probed = crate::walk::run_metadata_probed(
        congestion::Side::Destination,
        congestion::MetadataOp::Stat,
        tokio::fs::symlink_metadata(dst),
    )
    .await;
    match probed {
        Ok(metadata) => Ok(Some(metadata)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if ctx.settings.expand_missing && src_metadata.is_dir() {
                let expanded = expand_missing_tree(
                    ctx.prog_track,
                    src,
                    dst,
                    ctx.source_root,
                    CompareResult::DstMissing,
                    ctx.log,
                    ctx.settings,
                )
                .await?;
                *cmp_summary += expanded;
            } else {
                cmp_summary.mismatch[src_obj_type][CompareResult::DstMissing] += 1;
                ctx.log
                    .log_mismatch(
                        CompareResult::DstMissing,
                        Some(src_obj_type),
                        src,
                        None,
                        dst,
                    )
                    .await?;
            }
            Ok(None)
        }
        Err(err) => Err(err).context(format!("failed reading metadata from {:?}", &dst)),
    }
}

async fn compare_entries_equal(
    src: &std::path::Path,
    src_metadata: &std::fs::Metadata,
    src_obj_type: ObjType,
    dst: &std::path::Path,
    dst_metadata: &std::fs::Metadata,
    settings: &Settings,
    leaf_guard: Option<LeafGuard>,
) -> Result<bool> {
    let obj_compare = &settings.compare[src_obj_type];
    let metadata_matches = is_file_type_same(src_metadata, dst_metadata)
        && if src_obj_type == ObjType::File {
            filecmp::regular_file_metadata_equal(obj_compare, src_metadata, dst_metadata)
        } else {
            filecmp::metadata_equal(obj_compare, src_metadata, dst_metadata)
        };
    if !metadata_matches {
        return Ok(false);
    }
    if !obj_compare.content {
        return Ok(true);
    }
    match src_obj_type {
        ObjType::File => {
            compare_file_contents(
                src,
                src_metadata,
                dst,
                dst_metadata,
                settings.chunk_size,
                leaf_guard,
            )
            .await
        }
        ObjType::Symlink => compare_symlink_targets(src, dst).await,
        ObjType::Dir | ObjType::Other => Ok(true),
    }
}

async fn scan_src_entries<F: Fn(&anyhow::Error)>(
    ctx: &CmpCtx<'_>,
    src: &std::path::Path,
    dst: &std::path::Path,
    children: &mut ChildComparisons<F>,
    cmp_summary: &mut Summary,
    mut processed_files: Option<&mut std::collections::HashSet<std::ffi::OsString>>,
) -> Result<bool> {
    tracing::debug!("process contents of 'src' directory");
    let mut src_entries = tokio::fs::read_dir(src)
        .await
        .with_context(|| format!("cannot open directory {src:?} for reading"))?;
    // iterate through src entries and recursively call "cmp" on each one
    loop {
        children.drain_ready(cmp_summary)?;
        if ctx.settings.exit_early && cmp_summary.has_differences() {
            // unvisited source names cannot be classified as destination-only
            drop(src_entries);
            return Ok(true);
        }
        let Some((src_entry, entry_file_type)) =
            crate::walk::next_entry_probed(&mut src_entries, congestion::Side::Source, || {
                format!("failed traversing directory {:?}", &src)
            })
            .await?
        else {
            break;
        };
        let entry_path = src_entry.path();
        let entry_name = entry_path.file_name().unwrap();
        // apply filter if configured
        if let Some(ref filter) = ctx.settings.filter {
            // compute relative path from source_root for filter matching
            let relative_path = crate::walk::relative_to_root(&entry_path, ctx.source_root);
            if filter_excludes_entry(filter, relative_path, entry_file_type, cmp_summary) {
                continue;
            }
        }
        if let Some(processed) = processed_files.as_mut() {
            processed.insert(entry_name.to_owned());
        }
        let dst_path = dst.join(entry_name);
        let prog_track = ctx.prog_track;
        let log = ctx.log.clone();
        let settings = ctx.settings.clone();
        let source_root = ctx.source_root.to_owned();
        let dest_root = ctx.dest_root.to_owned();
        // for positively-known leaf entries (file/symlink/special), acquire a leaf permit BEFORE
        // spawning so we don't create unbounded tasks. We deliberately skip pre-acquire when
        // `entry_file_type` is None: the entry could actually be a directory, and chained
        // unknown-typed directories holding permits while recursing would deadlock the pool. Known
        // directories also skip pre-acquire. Metadata-only leaves use the pending-meta semaphore
        // (holding no data fd); regular files under `f:content` draw directly from OpenFile so
        // content reads stay inside OpenFile without ever nesting PendingMeta -> OpenFile.
        let leaf_guard = match entry_file_type {
            Some(ft) if !ft.is_dir() => {
                if ft.is_file() && settings.compare[ObjType::File].content {
                    Some(LeafGuard::OpenFile(throttle::open_file_permit().await))
                } else {
                    Some(LeafGuard::PendingMeta(
                        throttle::pending_meta_permit().await,
                    ))
                }
            }
            _ => None,
        };
        let do_cmp = async move {
            cmp_internal(
                prog_track,
                &entry_path,
                &dst_path,
                &source_root,
                &dest_root,
                &log,
                &settings,
                leaf_guard,
            )
            .await
        };
        children.tasks.spawn(do_cmp);
    }
    // unfortunately ReadDir is opening file-descriptors and there's not a good way to limit this,
    // one thing we CAN do however is to drop it as soon as we're done with it
    drop(src_entries);
    Ok(false)
}

async fn scan_dst_only_entries<F: Fn(&anyhow::Error)>(
    ctx: &CmpCtx<'_>,
    src: &std::path::Path,
    dst: &std::path::Path,
    processed_files: &std::collections::HashSet<std::ffi::OsString>,
    children: &mut ChildComparisons<F>,
    cmp_summary: &mut Summary,
) -> Result<()> {
    tracing::debug!("process contents of 'dst' directory");
    let mut dst_entries = tokio::fs::read_dir(dst)
        .await
        .with_context(|| format!("cannot open directory {:?} for reading", &dst))?;
    // iterate through dst entries and log each one that's not present in src
    loop {
        children.drain_ready(cmp_summary)?;
        if ctx.settings.exit_early && cmp_summary.has_differences() {
            break;
        }
        let Some((dst_entry, entry_file_type)) =
            crate::walk::next_entry_probed(&mut dst_entries, congestion::Side::Destination, || {
                format!("failed traversing directory {:?}", &dst)
            })
            .await?
        else {
            break;
        };
        let entry_path = dst_entry.path();
        let entry_name = entry_path.file_name().unwrap();
        if processed_files.contains(entry_name) {
            // we already must have considered this file, skip it
            continue;
        }
        // apply filter if configured - if this entry would be filtered, don't report as missing
        if let Some(ref filter) = ctx.settings.filter {
            // compute relative path from dest_root for filter matching
            let relative_path = crate::walk::relative_to_root(&entry_path, ctx.dest_root);
            if filter_excludes_entry(filter, relative_path, entry_file_type, cmp_summary) {
                continue;
            }
        }
        tracing::debug!("found a new entry in the 'dst' directory");
        let dst_path = dst.join(entry_name);
        let dst_entry_metadata = crate::walk::run_metadata_probed(
            congestion::Side::Destination,
            congestion::MetadataOp::Stat,
            tokio::fs::symlink_metadata(&dst_path),
        )
        .await
        .with_context(|| format!("failed reading metadata from {:?}", &dst_path))?;
        let dst_obj_type = obj_type(&dst_entry_metadata);
        if ctx.settings.expand_missing && dst_entry_metadata.is_dir() {
            let expanded = expand_missing_tree(
                ctx.prog_track,
                &dst_path,
                &src.join(entry_name),
                ctx.dest_root,
                CompareResult::SrcMissing,
                ctx.log,
                ctx.settings,
            )
            .await
            .inspect_err(|error| {
                tracing::error!("expand_missing_tree: {dst_path:?} failed with: {error:#}");
            });
            children.add_result(cmp_summary, expanded)?;
        } else {
            if dst_entry_metadata.is_file() {
                cmp_summary.dst_bytes += dst_entry_metadata.len();
            }
            cmp_summary.mismatch[dst_obj_type][CompareResult::SrcMissing] += 1;
            ctx.log
                .log_mismatch(
                    CompareResult::SrcMissing,
                    None,
                    &src.join(entry_name),
                    Some(dst_obj_type),
                    &dst_path,
                )
                .await?;
        }
    }
    // unfortunately ReadDir is opening file-descriptors and there's not a good way to limit this,
    // one thing we CAN do however is to drop it as soon as we're done with it
    drop(dst_entries);
    Ok(())
}

fn filter_excluded_root_summary(
    src: &std::path::Path,
    source_root: &std::path::Path,
    src_metadata: &std::fs::Metadata,
    settings: &Settings,
) -> Option<Summary> {
    if src == source_root
        && let Some(filter) = &settings.filter
        && let Some(name) = src.file_name()
        && !matches!(
            filter.should_include_root_item(name.as_ref(), src_metadata.is_dir()),
            crate::filter::FilterResult::Included
        )
    {
        // root item filtered out, return summary with skipped count
        let mut summary = Summary::default();
        summary.skipped[obj_type(src_metadata)] += 1;
        return Some(summary);
    }
    None
}

#[instrument(skip(prog_track, leaf_guard))]
#[async_recursion]
#[expect(
    clippy::too_many_arguments,
    reason = "recursive comparison threads traversal roots, log, settings, and leaf admission"
)]
async fn cmp_internal(
    prog_track: &'static progress::Progress,
    src: &std::path::Path,
    dst: &std::path::Path,
    source_root: &std::path::Path,
    dest_root: &std::path::Path,
    log: &LogWriter,
    settings: &Settings,
    mut leaf_guard: Option<LeafGuard>,
) -> Result<Summary> {
    let _prog_guard = prog_track.ops.guard();
    tracing::debug!("reading source metadata");
    // it is impossible for src not exist other than user passing invalid path (which is an error)
    let src_metadata = crate::walk::run_metadata_probed(
        congestion::Side::Source,
        congestion::MetadataOp::Stat,
        tokio::fs::symlink_metadata(src),
    )
    .await
    .with_context(|| format!("failed reading metadata from {:?}", &src))?;
    // apply filter to root item (when src == source_root, this is the initial call)
    if let Some(summary) = filter_excluded_root_summary(src, source_root, &src_metadata, settings) {
        return Ok(summary);
    }
    let ctx = CmpCtx {
        prog_track,
        source_root,
        dest_root,
        log,
        settings,
    };
    let mut cmp_summary = Summary::default();
    let src_obj_type = obj_type(&src_metadata);
    // track file sizes for the summary
    if src_metadata.is_file() {
        cmp_summary.src_bytes += src_metadata.len();
    }
    let Some(dst_metadata) = fetch_dst_metadata(
        &ctx,
        src,
        &src_metadata,
        src_obj_type,
        dst,
        &mut cmp_summary,
    )
    .await?
    else {
        return Ok(cmp_summary);
    };
    if dst_metadata.is_file() {
        cmp_summary.dst_bytes += dst_metadata.len();
    }
    let is_same = compare_entries_equal(
        src,
        &src_metadata,
        src_obj_type,
        dst,
        &dst_metadata,
        settings,
        leaf_guard.take(),
    )
    .await?;
    if is_same {
        cmp_summary.mismatch[src_obj_type][CompareResult::Same] += 1;
    } else {
        // we use the src type for the summary attribution
        cmp_summary.mismatch[src_obj_type][CompareResult::Different] += 1;
        let dst_obj_type = obj_type(&dst_metadata);
        log.log_mismatch(
            CompareResult::Different,
            Some(src_obj_type),
            src,
            Some(dst_obj_type),
            dst,
        )
        .await?;
        if settings.exit_early {
            return Ok(cmp_summary);
        }
    }
    if !src_metadata.is_dir() || !dst_metadata.is_dir() {
        // nothing more to do
        return Ok(cmp_summary);
    }
    let mut children = ChildComparisons::new(settings.fail_early, |error| {
        tracing::error!("cmp: {src:?} vs {dst:?} failed with: {error:#}");
    });
    // track processed names only when we will also scan dst for destination-only entries
    let mut processed_files = (!settings.is_subset).then(std::collections::HashSet::new);
    let exited_early = scan_src_entries(
        &ctx,
        src,
        dst,
        &mut children,
        &mut cmp_summary,
        processed_files.as_mut(),
    )
    .await?;
    if !exited_early && let Some(processed_files) = processed_files {
        scan_dst_only_entries(
            &ctx,
            src,
            dst,
            &processed_files,
            &mut children,
            &mut cmp_summary,
        )
        .await?;
    }
    children.finish(cmp_summary).await
}

#[cfg(test)]
mod cmp_tests {
    use crate::copy;
    use crate::preserve;
    use crate::testutils;
    use enum_map::enum_map;
    use tracing_test::traced_test;

    use super::*;

    static PROGRESS: std::sync::LazyLock<progress::Progress> =
        std::sync::LazyLock::new(progress::Progress::new);
    static NO_PRESERVE_SETTINGS: std::sync::LazyLock<preserve::Settings> =
        std::sync::LazyLock::new(preserve::preserve_none);
    static DO_PRESERVE_SETTINGS: std::sync::LazyLock<preserve::Settings> =
        std::sync::LazyLock::new(preserve::preserve_all);

    #[tokio::test]
    async fn reports_child_errors_from_enumeration_and_final_join() -> Result<()> {
        let mut children = ChildComparisons::new(false, |_| {});
        let first = children
            .tasks
            .spawn(async { anyhow::bail!("first child failed") });
        let (release, wait) = tokio::sync::oneshot::channel();
        children.tasks.spawn(async {
            wait.await?;
            anyhow::bail!("second child failed")
        });
        while !first.is_finished() {
            tokio::task::yield_now().await;
        }
        let mut summary = Summary::default();
        children.drain_ready(&mut summary)?;
        assert_eq!(children.tasks.len(), 1);
        release
            .send(())
            .expect("second child must still be waiting");
        let error = children.finish(summary).await.expect_err("child errors");
        let message = error.to_string();
        assert!(message.contains("first child failed"), "{message}");
        assert!(message.contains("second child failed"), "{message}");
        Ok(())
    }

    #[tokio::test]
    async fn fail_early_preserves_the_child_error_and_releases_a_blocked_sibling() -> Result<()> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut children = ChildComparisons::new(true, |_| {});
            let (started, running) = tokio::sync::oneshot::channel();
            let (mut release, wait) = tokio::sync::oneshot::channel::<()>();
            children.tasks.spawn(async move {
                let _ = started.send(());
                wait.await?;
                Ok(Summary::default())
            });
            running.await?;
            let failed = children.tasks.spawn(async {
                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                    .context("could not compare the child")
            });
            while !failed.is_finished() {
                tokio::task::yield_now().await;
            }
            let error = children
                .drain_ready(&mut Summary::default())
                .expect_err("fail-early must return the completed child error");
            assert_eq!(error.to_string(), "could not compare the child");
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::PermissionDenied)
            );
            assert!(!release.is_closed());
            drop(children);
            release.closed().await;
            anyhow::Ok(())
        })
        .await
        .context("the sibling should be released when the comparison stops")?
    }

    async fn setup_test_dirs(preserve: bool) -> Result<testutils::TestDir> {
        let tmp_dir = testutils::setup_test_dir().await?;
        let test_path = tmp_dir.as_path();
        copy::copy(
            &PROGRESS,
            &test_path.join("foo"),
            &test_path.join("bar"),
            &copy::Settings {
                reflink: crate::copy_data::ReflinkMode::default(),
                sparse: crate::copy_data::SparsePolicy::default(),
                local_copy_handoff: copy::LocalCopyHandoff::default(),
                cache_hints: crate::copy_data::CacheHints::default(),
                local_copy_buffer_retention_limit: crate::copy_data::BufferRetentionLimit::default(
                ),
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
            if preserve {
                &DO_PRESERVE_SETTINGS
            } else {
                &NO_PRESERVE_SETTINGS
            },
            false,
        )
        .await?;
        Ok(tmp_dir)
    }

    async fn truncate_file(path: &str) -> Result<()> {
        let file = tokio::fs::File::create(path).await?;
        file.set_len(0).await?;
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn check_basic_cmp() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // drop 1 file from src and backdate foo/bar so its mtime differs from bar/bar below
        tokio::fs::remove_file(&tmp_dir.join("foo").join("bar").join("1.txt")).await?;
        let distinct_mtime = filetime::FileTime::from_system_time(
            std::time::SystemTime::now() - std::time::Duration::from_secs(2),
        );
        filetime::set_file_mtime(tmp_dir.join("foo").join("bar"), distinct_mtime)?;
        // modify 1 file in dst
        truncate_file(
            tmp_dir
                .join("bar")
                .join("baz")
                .join("4.txt")
                .to_str()
                .unwrap(),
        )
        .await?;
        // drop 1 (other) file from dst
        tokio::fs::remove_file(&tmp_dir.join("bar").join("bar").join("2.txt")).await?;
        // create one more file in dst -- this will also modify the mtime of the directory
        tokio::fs::File::create(&tmp_dir.join("bar").join("baz").join("7.txt")).await?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Symlink => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Other => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::new(
                Some(tmp_dir.join("cmp.log").as_path()),
                false,
                crate::OutputFormat::Text,
            )
            .await?,
            &compare_settings,
        )
        .await?;
        let mismatch: Mismatch = enum_map! {
            ObjType::File => enum_map! {
                CompareResult::Different => 1,
                CompareResult::Same => 2,
                CompareResult::SrcMissing => 2,
                CompareResult::DstMissing => 1,
            },
            ObjType::Dir => enum_map! {
                CompareResult::Different => 2,
                CompareResult::Same => 1,
                CompareResult::SrcMissing => 0,
                CompareResult::DstMissing => 0,
            },
            ObjType::Symlink => enum_map! {
                CompareResult::Different => 0,
                CompareResult::Same => 2,
                CompareResult::SrcMissing => 0,
                CompareResult::DstMissing => 0,
            },
            ObjType::Other => enum_map! {
                CompareResult::Different => 0,
                CompareResult::Same => 0,
                CompareResult::SrcMissing => 0,
                CompareResult::DstMissing => 0,
            },
        };
        assert_eq!(summary.mismatch, mismatch);
        // src has 4 regular files of 1 byte each (0.txt, bar/2.txt, bar/3.txt, baz/4.txt)
        assert_eq!(summary.src_bytes, 4);
        // dst has: 0.txt(1B), bar/1.txt(1B, SrcMissing), bar/3.txt(1B), baz/4.txt(0B, truncated), baz/7.txt(0B, SrcMissing)
        assert_eq!(summary.dst_bytes, 3);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_with_filter_excludes_files() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // setup: src=foo, dst=bar (identical at this point)
        // add a file to dst that would be reported as SrcMissing
        tokio::fs::write(&tmp_dir.join("bar").join("extra.txt"), "extra").await?;
        // without filter, should report extra.txt as SrcMissing
        let compare_settings_no_filter = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings_no_filter,
        )
        .await?;
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            1
        );
        // with filter excluding extra.txt, should not report it
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("extra.txt")?;
        let compare_settings_with_filter = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings_with_filter,
        )
        .await?;
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            0
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_with_include_only_compares_matching() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // setup: src=foo, dst=bar (identical at this point)
        // modify a file that won't be included
        tokio::fs::write(&tmp_dir.join("bar").join("bar").join("1.txt"), "modified").await?;
        // with include pattern for only *.rs files, the .txt modification shouldn't appear
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("*.rs")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // no differences should be reported since all .txt files are excluded
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Different], 0);
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 0);
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            0
        );
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            0
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_with_path_pattern_filters_nested() -> Result<()> {
        // test that path-based patterns like "bar/*.txt" work correctly when recursing
        // this verifies source_root tracking is working properly
        let tmp_dir = setup_test_dirs(true).await?;
        // test structure:
        // foo/bar/1.txt, foo/bar/2.txt, foo/bar/3.txt
        // foo/baz/4.txt, foo/baz/5.txt (symlink), foo/baz/6.txt (symlink)
        // filter: only include bar/*.txt
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("bar/*.txt")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // should only compare files in bar/ subdirectory (3 files: 1.txt, 2.txt, 3.txt)
        // all should be "Same" since we copied foo to bar earlier
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::Same],
            3,
            "should have 3 same files from bar/*.txt pattern"
        );
        // files in baz/ should not be compared (filtered out)
        // 0.txt at root should not be compared
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Different], 0);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_filter_applies_to_root_file() -> Result<()> {
        // test that filters apply to the root item itself
        let tmp_dir = testutils::create_temp_dir().await?;
        // create two different files
        tokio::fs::write(tmp_dir.join("test.txt"), "content1").await?;
        tokio::fs::write(tmp_dir.join("test2.txt"), "content2").await?;
        // filter: only include *.rs files
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("*.rs")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        // compare test.txt vs test2.txt - should be filtered out (not *.rs)
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("test.txt"),
            &tmp_dir.join("test2.txt"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // should return empty summary since root file is filtered
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 0);
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Different], 0);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_filter_excludes_root_directory() -> Result<()> {
        // test that filters apply to root directories
        let tmp_dir = testutils::setup_test_dir().await?;
        // filter: exclude directories named "foo"
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("foo")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        // compare foo vs bar - foo should be filtered out
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // should return empty summary since root dir is excluded
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Same], 0);
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Different], 0);
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 0);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_combined_include_exclude_patterns() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // include all .txt files, but exclude bar/2.txt specifically
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("**/*.txt")?;
        filter.add_exclude("bar/2.txt")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // should compare: 0.txt, bar/1.txt, bar/3.txt, baz/4.txt = 4 files (same)
        // should skip: bar/2.txt (excluded by pattern), 5.txt and 6.txt (symlinks, no match for *.txt in src dir) = 1 file + 2 symlinks
        // note: the pattern **/*.txt only matches files with .txt extension, but 5.txt and 6.txt in baz are symlinks
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::Same],
            4,
            "should compare 4 .txt files as same"
        );
        // bar/2.txt is skipped for both src and dst traversal = 2 skipped
        assert_eq!(
            summary.skipped[ObjType::File],
            2,
            "should skip 2 files (bar/2.txt on src and dst)"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn cmp_skipped_counts_comprehensive() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // exclude bar/ directory entirely
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("bar/")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // compared: 0.txt (same), baz/4.txt (same) = 2 files
        // compared: baz/5.txt symlink (same), baz/6.txt symlink (same) = 2 symlinks
        // skipped: bar directory in src and dst = 2 dirs (cmp traverses both)
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::Same],
            2,
            "should compare 2 files as same"
        );
        assert_eq!(
            summary.mismatch[ObjType::Symlink][CompareResult::Same],
            2,
            "should compare 2 symlinks as same"
        );
        assert_eq!(
            summary.skipped[ObjType::Dir],
            2,
            "should skip 2 directories (bar in src + bar in dst)"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_dst_reports_all_entries() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // remove bar/bar directory entirely from dst
        tokio::fs::remove_dir_all(&tmp_dir.join("bar").join("bar")).await?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // bar/bar dir has: bar/ (1 dir) + 1.txt, 2.txt, 3.txt (3 files)
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::DstMissing],
            1,
            "should report 1 directory as DstMissing"
        );
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            3,
            "should report 3 files as DstMissing"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_src_reports_all_entries() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // create a new subdir in dst with files
        let newdir = tmp_dir.join("bar").join("newdir");
        tokio::fs::create_dir(&newdir).await?;
        tokio::fs::write(newdir.join("a.txt"), "a").await?;
        tokio::fs::write(newdir.join("b.txt"), "b").await?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::SrcMissing],
            1,
            "should report 1 directory as SrcMissing"
        );
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            2,
            "should report 2 files as SrcMissing"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_dst_deeply_nested() -> Result<()> {
        // verify expansion recurses through multiple directory levels
        let tmp_dir = testutils::create_temp_dir().await?;
        let src = tmp_dir.join("src");
        let dst = tmp_dir.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        // create src/a/b/c/d.txt -- 3 dirs deep
        let deep = src.join("a").join("b").join("c");
        tokio::fs::create_dir_all(&deep).await?;
        tokio::fs::write(deep.join("d.txt"), "d").await?;
        // also add a sibling file at an intermediate level
        tokio::fs::write(src.join("a").join("b").join("mid.txt"), "m").await?;
        // dst exists but is empty -- everything in src is DstMissing
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &src,
            &dst,
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // dirs: a, a/b, a/b/c = 3 DstMissing dirs
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::DstMissing],
            3,
            "should report 3 nested directories as DstMissing"
        );
        // files: a/b/c/d.txt, a/b/mid.txt = 2 DstMissing files
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            2,
            "should report 2 files as DstMissing"
        );
        // src_bytes: d.txt(1) + mid.txt(1) = 2
        assert_eq!(
            summary.src_bytes, 2,
            "should track bytes for expanded files"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_src_deeply_nested() -> Result<()> {
        // verify expansion recurses for SrcMissing through multiple levels
        let tmp_dir = testutils::create_temp_dir().await?;
        let src = tmp_dir.join("src");
        let dst = tmp_dir.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        // create dst/x/y/z.txt -- dirs only in dst
        let deep = dst.join("x").join("y");
        tokio::fs::create_dir_all(&deep).await?;
        tokio::fs::write(deep.join("z.txt"), "zz").await?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &src,
            &dst,
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // dirs: x, x/y = 2 SrcMissing dirs
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::SrcMissing],
            2,
            "should report 2 nested directories as SrcMissing"
        );
        // files: x/y/z.txt = 1 SrcMissing file
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            1,
            "should report 1 file as SrcMissing"
        );
        // dst_bytes: z.txt(2)
        assert_eq!(
            summary.dst_bytes, 2,
            "should track bytes for expanded files"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_with_exclude_filter() -> Result<()> {
        // verify that filters are applied during expansion. exclude *.log files
        // from the missing subtree
        let tmp_dir = testutils::create_temp_dir().await?;
        let src = tmp_dir.join("src");
        let dst = tmp_dir.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        // src/missing_dir/ has mixed files
        let missing = src.join("missing_dir");
        tokio::fs::create_dir(&missing).await?;
        tokio::fs::write(missing.join("keep.txt"), "k").await?;
        tokio::fs::write(missing.join("skip.log"), "s").await?;
        tokio::fs::write(missing.join("also_keep.txt"), "a").await?;
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("*.log")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &src,
            &dst,
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // missing_dir itself = 1 DstMissing dir
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::DstMissing], 1,);
        // only keep.txt and also_keep.txt should be reported. skip.log is filtered
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            2,
            "should report only non-excluded files as DstMissing"
        );
        // skip.log should be counted as skipped
        assert_eq!(
            summary.skipped[ObjType::File],
            1,
            "should count excluded file as skipped"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_with_include_filter() -> Result<()> {
        // verify that include filters restrict which children are reported during expansion
        let tmp_dir = testutils::create_temp_dir().await?;
        let src = tmp_dir.join("src");
        let dst = tmp_dir.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        // src/data/ has a mix of file types
        let data = src.join("data");
        tokio::fs::create_dir(&data).await?;
        tokio::fs::write(data.join("a.rs"), "fn main() {}").await?;
        tokio::fs::write(data.join("b.txt"), "hello").await?;
        tokio::fs::write(data.join("c.rs"), "fn test() {}").await?;
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("**/*.rs")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &src,
            &dst,
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // data dir = 1 DstMissing dir
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::DstMissing], 1,);
        // only a.rs and c.rs should be reported. b.txt is filtered out
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            2,
            "should report only included files as DstMissing"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_with_nested_path_filter() -> Result<()> {
        // verify path-based patterns work correctly during expansion.
        // only include files under a specific nested path
        let tmp_dir = testutils::create_temp_dir().await?;
        let src = tmp_dir.join("src");
        let dst = tmp_dir.join("dst");
        tokio::fs::create_dir(&src).await?;
        tokio::fs::create_dir(&dst).await?;
        // src/top/ has two subdirs: keep/ and skip/
        let top = src.join("top");
        let keep = top.join("keep");
        let skip = top.join("skip");
        tokio::fs::create_dir_all(&keep).await?;
        tokio::fs::create_dir_all(&skip).await?;
        tokio::fs::write(keep.join("1.txt"), "1").await?;
        tokio::fs::write(keep.join("2.txt"), "2").await?;
        tokio::fs::write(skip.join("3.txt"), "3").await?;
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_include("top/keep/**")?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: true,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &src,
            &dst,
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // only keep/ subtree: keep dir(1) + top dir(1) = 2 dirs. skip dir is filtered
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::DstMissing],
            2,
            "should report top and keep dirs as DstMissing"
        );
        // only 1.txt and 2.txt from keep/
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            2,
            "should report only files under keep/ as DstMissing"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn expand_missing_false_preserves_original_behavior() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // remove bar/bar directory entirely from dst
        tokio::fs::remove_dir_all(&tmp_dir.join("bar").join("bar")).await?;
        let compare_settings = Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings::default(),
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: None,
            chunk_size: 0,
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        // without expand_missing, only the top-level dir is reported
        assert_eq!(
            summary.mismatch[ObjType::Dir][CompareResult::DstMissing],
            1,
            "should report only 1 directory as DstMissing"
        );
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            0,
            "should not report individual files as DstMissing"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_ignores_dst_only_entries_and_counts_only_compared_dst_bytes() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // add extra files and an extra nested subtree in dst (also updates dst dir mtimes)
        tokio::fs::write(tmp_dir.join("bar").join("extra_root.txt"), "extra root").await?;
        tokio::fs::write(
            tmp_dir.join("bar").join("bar").join("extra_child.txt"),
            "extra child",
        )
        .await?;
        let extra_dir = tmp_dir.join("bar").join("extra_dir");
        tokio::fs::create_dir(&extra_dir).await?;
        tokio::fs::write(extra_dir.join("nested.txt"), "nested extra data").await?;
        let log_path = tmp_dir.join("subset.log");
        let log =
            LogWriter::new(Some(log_path.as_path()), false, crate::OutputFormat::Json).await?;
        let compare_settings = Settings {
            is_subset: true,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            ..Default::default()
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &log,
            &compare_settings,
        )
        .await?;
        log.finish().await?;
        assert!(!summary.has_differences(), "expected no subset differences");
        // src has 5 regular files (0.txt, bar/1.txt, bar/2.txt, bar/3.txt, baz/4.txt), 1 byte each
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 5);
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Same], 3);
        assert_eq!(summary.mismatch[ObjType::Symlink][CompareResult::Same], 2);
        for (_, counts) in &summary.mismatch {
            assert_eq!(counts[CompareResult::SrcMissing], 0);
            assert_eq!(counts[CompareResult::DstMissing], 0);
            assert_eq!(counts[CompareResult::Different], 0);
        }
        assert_eq!(summary.src_bytes, 5);
        // extra dst files must not be included in dst_bytes
        assert_eq!(summary.dst_bytes, 5);
        assert!(
            tokio::fs::read_to_string(&log_path).await?.is_empty(),
            "expected no logged mismatches"
        );
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_reports_dst_missing_different_and_type_mismatch() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // 1. remove one file from dst -> DstMissing
        tokio::fs::remove_file(tmp_dir.join("bar").join("bar").join("2.txt")).await?;
        // 2. modify one file in dst -> Different
        truncate_file(
            tmp_dir
                .join("bar")
                .join("0.txt")
                .to_str()
                .expect("utf-8 path"),
        )
        .await?;
        // 3. replace baz/ directory in dst with a regular file -> Dir Different (type mismatch)
        tokio::fs::remove_dir_all(tmp_dir.join("bar").join("baz")).await?;
        tokio::fs::write(tmp_dir.join("bar").join("baz"), "not a dir").await?;
        // 4. add extra files in dst -> ignored in subset mode
        tokio::fs::write(tmp_dir.join("bar").join("extra.txt"), "extra").await?;
        tokio::fs::write(tmp_dir.join("bar").join("bar").join("extra2.txt"), "extra2").await?;
        let log_path = tmp_dir.join("subset_diff.log");
        let log =
            LogWriter::new(Some(log_path.as_path()), false, crate::OutputFormat::Json).await?;
        let compare_settings = Settings {
            is_subset: true,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            ..Default::default()
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &log,
            &compare_settings,
        )
        .await?;
        log.finish().await?;
        assert!(summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 2); // bar/1.txt, bar/3.txt
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Different], 1); // 0.txt
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            1
        ); // bar/2.txt
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Same], 2); // root, bar/
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Different], 1); // baz/ replaced by file
        for (_, counts) in &summary.mismatch {
            assert_eq!(counts[CompareResult::SrcMissing], 0);
        }
        let log_content = tokio::fs::read_to_string(&log_path).await?;
        assert!(log_content.contains("\"result\":\"dst_missing\""));
        assert!(log_content.contains("\"result\":\"different\""));
        assert!(!log_content.contains("\"result\":\"src_missing\""));
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_expand_missing_expands_dst_missing_only() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // remove bar/bar from dst -> DstMissing subtree (1 dir + 3 files)
        tokio::fs::remove_dir_all(tmp_dir.join("bar").join("bar")).await?;
        // add an extra subtree only in dst -> must be ignored even with expand_missing
        let extra = tmp_dir.join("bar").join("dst_only_dir");
        tokio::fs::create_dir(&extra).await?;
        tokio::fs::write(extra.join("a.txt"), "a").await?;
        tokio::fs::write(extra.join("b.txt"), "b").await?;
        let compare_settings = Settings {
            expand_missing: true,
            is_subset: true,
            ..Default::default()
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::DstMissing], 1);
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            3
        );
        for (_, counts) in &summary.mismatch {
            assert_eq!(counts[CompareResult::SrcMissing], 0);
        }
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_does_not_read_dst_directories() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        struct RestoreMode {
            path: std::path::PathBuf,
            mode: u32,
        }
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(
                    &self.path,
                    std::fs::Permissions::from_mode(self.mode),
                );
            }
        }
        let tmp_dir = setup_test_dirs(true).await?;
        let dst_sub = tmp_dir.join("bar").join("bar");
        tokio::fs::write(dst_sub.join("extra.txt"), "extra").await?;
        // make dst/bar execute-only (0o111): lstat of known children succeeds, read_dir fails EACCES
        tokio::fs::set_permissions(&dst_sub, std::fs::Permissions::from_mode(0o111)).await?;
        let _restore = RestoreMode {
            path: dst_sub.clone(),
            mode: 0o755,
        };
        let subset_settings = Settings {
            is_subset: true,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings {
                    mtime: true,
                    ..Default::default()
                },
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            ..Default::default()
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &subset_settings,
        )
        .await?;
        assert!(!summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 5);
        // root bypasses 0o111 read restrictions, so only assert two-way EACCES when non-root
        if !nix::unistd::geteuid().is_root() {
            let full_settings = Settings {
                is_subset: false,
                ..subset_settings
            };
            let err = cmp(
                &PROGRESS,
                &tmp_dir.join("foo"),
                &tmp_dir.join("bar"),
                &LogWriter::silent().await?,
                &full_settings,
            )
            .await
            .expect_err("two-way cmp must fail reading an execute-only dst directory");
            assert_eq!(
                err.chain()
                    .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::PermissionDenied),
                "unexpected error: {err:#}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_with_filter_skips_only_source_entries() -> Result<()> {
        let tmp_dir = setup_test_dirs(true).await?;
        // add an extra excluded file only in dst; subset mode should never see or count it
        tokio::fs::write(tmp_dir.join("bar").join("dst_only.log"), "ignored").await?;
        let mut filter = crate::filter::FilterSettings::new();
        filter.add_exclude("bar/")?;
        filter.add_exclude("*.log")?;
        let compare_settings = Settings {
            is_subset: true,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            filter: Some(filter),
            ..Default::default()
        };
        let summary = cmp(
            &PROGRESS,
            &tmp_dir.join("foo"),
            &tmp_dir.join("bar"),
            &LogWriter::silent().await?,
            &compare_settings,
        )
        .await?;
        assert!(!summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 2);
        // only src's bar/ is skipped (1 dir, not 2), and dst_only.log is never visited
        assert_eq!(summary.skipped[ObjType::Dir], 1);
        assert_eq!(summary.skipped[ObjType::File], 0);
        Ok(())
    }

    #[tokio::test]
    #[traced_test]
    async fn is_subset_handles_root_shapes() -> Result<()> {
        let tmp_dir = testutils::create_temp_dir().await?;
        let subset_settings = Settings {
            is_subset: true,
            compare: enum_map! {
                ObjType::File => filecmp::MetadataCmpSettings {
                    size: true,
                    ..Default::default()
                },
                ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                ObjType::Other => filecmp::MetadataCmpSettings::default(),
            },
            ..Default::default()
        };
        // 1. empty src dir is a subset of a non-empty dst dir
        let empty_src = tmp_dir.join("empty_src");
        let full_dst = tmp_dir.join("full_dst");
        tokio::fs::create_dir(&empty_src).await?;
        tokio::fs::create_dir(&full_dst).await?;
        tokio::fs::write(full_dst.join("extra.txt"), "extra").await?;
        let summary = cmp(
            &PROGRESS,
            &empty_src,
            &full_dst,
            &LogWriter::silent().await?,
            &subset_settings,
        )
        .await?;
        assert!(!summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::Same], 1);
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::SrcMissing],
            0
        );
        // 2. root file vs root file
        let src_file = tmp_dir.join("src.txt");
        let dst_file = tmp_dir.join("dst.txt");
        tokio::fs::write(&src_file, "abc").await?;
        tokio::fs::write(&dst_file, "abc").await?;
        let summary = cmp(
            &PROGRESS,
            &src_file,
            &dst_file,
            &LogWriter::silent().await?,
            &subset_settings,
        )
        .await?;
        assert!(!summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Same], 1);
        assert_eq!(summary.src_bytes, 3);
        assert_eq!(summary.dst_bytes, 3);
        // 3. root dst missing (without and with expand_missing)
        let missing_src = tmp_dir.join("missing_src");
        tokio::fs::create_dir(&missing_src).await?;
        tokio::fs::write(missing_src.join("child.txt"), "hi").await?;
        let missing_dst = tmp_dir.join("does_not_exist");
        let summary = cmp(
            &PROGRESS,
            &missing_src,
            &missing_dst,
            &LogWriter::silent().await?,
            &subset_settings,
        )
        .await?;
        assert_eq!(summary.mismatch[ObjType::Dir][CompareResult::DstMissing], 1);
        assert_eq!(
            summary.mismatch[ObjType::File][CompareResult::DstMissing],
            0
        );
        let expanded_summary = cmp(
            &PROGRESS,
            &missing_src,
            &missing_dst,
            &LogWriter::silent().await?,
            &Settings {
                expand_missing: true,
                ..subset_settings.clone()
            },
        )
        .await?;
        assert_eq!(
            expanded_summary.mismatch[ObjType::Dir][CompareResult::DstMissing],
            1
        );
        assert_eq!(
            expanded_summary.mismatch[ObjType::File][CompareResult::DstMissing],
            1
        );
        // 4. root type mismatch (file vs dir)
        let summary = cmp(
            &PROGRESS,
            &src_file,
            &full_dst,
            &LogWriter::silent().await?,
            &subset_settings,
        )
        .await?;
        assert!(summary.has_differences());
        assert_eq!(summary.mismatch[ObjType::File][CompareResult::Different], 1);
        Ok(())
    }

    #[test]
    fn path_to_json_string_utf8() {
        let path = std::path::Path::new("/foo/bar/baz.txt");
        assert_eq!(path_to_json_string(path), "/foo/bar/baz.txt");
    }

    #[test]
    fn path_to_json_string_non_utf8() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        // embed 0xFF byte in the middle
        let os_str = OsStr::from_bytes(b"/tmp/bad\xffname.txt");
        let path = std::path::Path::new(os_str);
        assert_eq!(path_to_json_string(path), "/tmp/bad\\xffname.txt");
    }

    #[test]
    fn path_to_json_string_multiple_bad_bytes() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let os_str = OsStr::from_bytes(b"\x80/ok/\xfe\xff/end");
        let path = std::path::Path::new(os_str);
        assert_eq!(path_to_json_string(path), "\\x80/ok/\\xfe\\xff/end");
    }

    #[test]
    fn path_to_json_string_escapes_backslashes() {
        // a path with a literal backslash must be escaped so it doesn't
        // collide with \xHH byte escapes
        let path = std::path::Path::new("/tmp/bad\\xffname.txt");
        assert_eq!(path_to_json_string(path), "/tmp/bad\\\\xffname.txt");
    }

    #[test]
    fn path_to_json_string_no_collision() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        // literal backslash-x-f-f in the filename
        let literal = std::path::Path::new("/tmp/bad\\xffname.txt");
        // actual 0xFF byte in the filename
        let raw = std::path::Path::new(OsStr::from_bytes(b"/tmp/bad\xffname.txt"));
        // these must produce different output
        assert_ne!(path_to_json_string(literal), path_to_json_string(raw));
    }

    /// Stress tests exercising max-files-in-flight saturation during cmp.
    mod max_files_in_flight_tests {
        use super::*;

        /// Deep + wide cmp: a directory tree deeper than the files-in-flight limit, with files at every
        /// level. Verifies directories do not retain pending-metadata permits across recursion.
        #[tokio::test]
        #[traced_test]
        async fn deep_tree_no_deadlock_under_files_in_flight_saturation() -> Result<()> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let src = tmp_dir.join("src");
            let dst = tmp_dir.join("dst");
            let depth = 20;
            let files_per_level = 5;
            let limit = 4;
            // create matching directory chains in src and dst, deeper than the permit limit
            let mut src_dir = src.clone();
            let mut dst_dir = dst.clone();
            for level in 0..depth {
                tokio::fs::create_dir_all(&src_dir).await?;
                tokio::fs::create_dir_all(&dst_dir).await?;
                for f in 0..files_per_level {
                    let name = format!("f{level}_{f}.txt");
                    let content = format!("L{level}F{f}");
                    tokio::fs::write(src_dir.join(&name), &content).await?;
                    tokio::fs::write(dst_dir.join(&name), &content).await?;
                }
                src_dir = src_dir.join(format!("d{level}"));
                dst_dir = dst_dir.join(format!("d{level}"));
            }
            let admission = crate::testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(limit);
            let compare_settings = Settings {
                fail_early: false,
                exit_early: false,
                expand_missing: false,
                is_subset: false,
                compare: enum_map::enum_map! {
                    ObjType::File => filecmp::MetadataCmpSettings { size: true, ..Default::default() },
                    ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                    ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                    ObjType::Other => filecmp::MetadataCmpSettings::default(),
                },
                filter: None,
                chunk_size: 0,
            };
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    cmp(
                        &PROGRESS,
                        &src,
                        &dst,
                        &LogWriter::silent().await?,
                        &compare_settings,
                    ),
                )
                .await
                .context("cmp timed out — possible deadlock")?
                .context("cmp failed")?;
            assert_eq!(
                summary.mismatch[ObjType::File][CompareResult::Same],
                depth * files_per_level
            );
            Ok(())
        }

        /// `expand_missing` under saturation: dst is empty, src is a deep tree.
        ///
        /// Verifies `expand_missing_tree`'s recursion bounds tasks under the permit cap.
        #[tokio::test]
        #[traced_test]
        async fn expand_missing_under_files_in_flight_saturation() -> Result<()> {
            let tmp_dir = testutils::create_temp_dir().await?;
            let src = tmp_dir.join("src");
            let dst = tmp_dir.join("dst");
            let depth = 10;
            let files_per_level = 5;
            let limit = 4;
            // create a deep tree in src; dst stays empty
            let mut dir = src.clone();
            for level in 0..depth {
                tokio::fs::create_dir_all(&dir).await?;
                for f in 0..files_per_level {
                    tokio::fs::write(dir.join(format!("f{level}_{f}.txt")), "x").await?;
                }
                dir = dir.join(format!("d{level}"));
            }
            tokio::fs::create_dir(&dst).await?;
            let admission = crate::testutils::AdmissionLimit::new().await;
            admission.set_files_in_flight(limit);
            let compare_settings = Settings {
                fail_early: false,
                exit_early: false,
                expand_missing: true,
                is_subset: false,
                compare: enum_map::enum_map! {
                    ObjType::File => filecmp::MetadataCmpSettings::default(),
                    ObjType::Dir => filecmp::MetadataCmpSettings::default(),
                    ObjType::Symlink => filecmp::MetadataCmpSettings::default(),
                    ObjType::Other => filecmp::MetadataCmpSettings::default(),
                },
                filter: None,
                chunk_size: 0,
            };
            let summary = admission
                .run_with_timeout(
                    std::time::Duration::from_secs(30),
                    cmp(
                        &PROGRESS,
                        &src,
                        &dst,
                        &LogWriter::silent().await?,
                        &compare_settings,
                    ),
                )
                .await
                .context("cmp timed out — possible deadlock")?
                .context("cmp failed")?;
            // every file under src is missing on dst
            assert_eq!(
                summary.mismatch[ObjType::File][CompareResult::DstMissing],
                depth * files_per_level
            );
            Ok(())
        }
    }
}
