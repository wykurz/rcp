//! Common utilities and types for RCP file operation tools
//!
//! This crate provides shared functionality used across all RCP tools (`rcp`, `rrm`, `rlink`, `rcmp`).
//! It includes core operations (copy, remove, link, compare), progress reporting, metadata preservation, and runtime configuration.
//!
//! # Core Modules
//!
//! - [`mod@copy`] - File copying operations with metadata preservation and error handling
//! - [`mod@rm`] - File removal operations
//! - [`mod@link`] - Hard-linking operations
//! - [`mod@cmp`] - File comparison operations (metadata-based)
//! - [`mod@preserve`] - Metadata preservation settings and operations
//! - [`mod@progress`] - Progress tracking and reporting
//! - [`mod@filecmp`] - File metadata comparison utilities
//! - [`mod@remote_tracing`] - Remote tracing support for distributed operations
//!
//! # Key Types
//!
//! ## `RcpdType`
//!
//! Identifies the role of a remote copy daemon:
//! - `Source` - reads files from source host
//! - `Destination` - writes files to destination host
//!
//! ## `ProgressType`
//!
//! Controls progress reporting display:
//! - `Auto` - automatically choose based on terminal type
//! - `ProgressBar` - animated progress bar (for interactive terminals)
//! - `TextUpdates` - periodic text updates (for logging/non-interactive)
//! - `json-lines` - compact timestamped copy and hard-link counters on stderr
//!
//! # Progress Reporting
//!
//! The crate provides a global progress tracking system accessible via [`get_progress()`].
//! Progress can be displayed in different formats depending on the execution context.
//!
//! Progress output goes to stderr, while logs go to stdout, allowing users to redirect logs to a file while still viewing interactive progress.
//!
//! # Runtime Configuration
//!
//! The [`run`] function provides a unified entry point for all RCP tools with support for:
//! - Progress tracking and reporting
//! - Logging configuration (quiet/verbose modes)
//! - Resource limits (max workers, leaf-operation descriptor admission, throttling)
//! - Tokio runtime setup
//! - Remote tracing integration
//!
//! # Examples
//!
//! ## Basic Copy Operation
//!
//! ```rust,no_run
//! use std::path::Path;
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let src = Path::new("/source");
//! let dst = Path::new("/destination");
//!
//! let settings = common::copy::Settings {
//!     reflink: Default::default(),
//!     sparse: Default::default(),
//!     local_copy_handoff: Default::default(),
//!     local_copy_buffer_retention_limit: Default::default(),
//!     dereference: false,
//!     fail_early: false,
//!     overwrite: false,
//!     overwrite_compare: Default::default(),
//!     overwrite_filter: None,
//!     ignore_existing: false,
//!     chunk_size: 0,
//!     skip_specials: false,
//!     remote_copy_buffer_size: 0,
//!     filter: None,
//!     dry_run: None,
//!     delete: None,
//! };
//! let preserve = common::preserve::preserve_none();
//!
//! let session = common::copy::CopySession::default();
//! let summary = common::copy(&session, src, dst, &settings, &preserve).await?;
//! println!("Copied {} files", summary.files_copied);
//! # Ok(())
//! # }
//! ```
//!
//! ## Metadata Comparison
//!
//! ```rust,no_run
//! use std::path::Path;
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let src = Path::new("/path1");
//! let dst = Path::new("/path2");
//!
//! // output differences to stdout (use false for quiet mode)
//! let log = common::cmp::LogWriter::new(None, true, common::OutputFormat::Json).await?;
//! let settings = common::cmp::Settings {
//!     fail_early: false,
//!     exit_early: false,
//!     expand_missing: false,
//!     is_subset: false,
//!     compare: Default::default(),
//!     filter: None,
//!     chunk_size: 0,
//! };
//!
//! let summary = common::cmp(src, dst, &log, &settings).await?;
//! log.finish().await?;
//! println!("Comparison complete: {}", summary);
//! # Ok(())
//! # }
//! ```

use anyhow::Context;
use std::io::IsTerminal;
use tracing::instrument;

mod auto_meta;
pub mod chmod;
pub mod cli;
pub mod cmp;
pub mod config;
pub mod copy;
pub mod copy_data;
pub mod delete;
mod dial9_telemetry;
pub mod dry_run;
pub mod error;
pub mod error_collector;
pub mod filegen;
pub mod filter;
pub mod histogram_logger;
pub mod histogram_panel;
pub mod host;
mod input_protection;
pub mod link;
pub mod observability;
/// Metadata preservation settings and platform-specific attribute setters.
pub mod preserve;
/// Tracing layer and message types for forwarding remote daemon logs and progress.
pub mod remote_tracing;
/// Recursive file and directory removal operations.
pub mod rm;
mod runtime_setup;
pub mod safedir;
mod settings_parse;
pub mod task_scope;
pub mod timing;

pub mod filecmp;
/// Sharded progress counters and terminal/JSON-Lines progress printers.
pub mod progress;
mod testutils;
pub mod toctou_check;
pub mod walk;
pub(crate) mod walk_driver;

pub use config::{
    AdmissionPolicy, AutoMetaThrottleConfig, ConcurrencyLimit, DryRunMode, DryRunWarnings,
    FilesInFlightSource, MIN_DEFAULT_FILES_IN_FLIGHT, OutputConfig, OutputFormat,
    ResolvedFilesInFlight, ResultOutput, RuntimeConfig, ThrottleConfig, TracingConfig,
};
pub use error::RunError;
// Re-export `Side` from the congestion crate so downstream binaries
// (rcp, rrm, …) and integration tests can pass `common::Side::Source` /
// `common::Side::Destination` to `walk::next_entry_probed` and friends
// without taking a direct dependency on `congestion`.
pub use congestion::{MetadataOp, Side};
pub use dial9_telemetry::{DIAL9_SHUTDOWN_TIMEOUT, Dial9Config, Dial9Scope, Dial9Scopes};
pub use progress::{RcpdProgressPrinter, SerializableProgress};
// Re-export the runtime-stat / trace-filename helpers that moved into
// `runtime_setup` so downstream binaries keep reaching them as
// `common::collect_runtime_stats`, etc.
pub use dry_run::DRY_RUN_TARGET;
pub use runtime_setup::{
    EndpointAdmission, NOTICE_TARGET, RemoteResources, collect_runtime_stats,
    generate_debug_log_filename, generate_trace_filename,
};
pub use settings_parse::{
    parse_compare_settings, parse_metadata_cmp_settings, parse_preserve_settings,
    validate_update_compare_vs_preserve,
};

/// Role of a remote copy daemon (`rcpd`) process.
// Define RcpdType in common since remote depends on common
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, enum_map::Enum)]
pub enum RcpdType {
    /// Daemon reading source files and sending them to the destination.
    Source,
    /// Daemon receiving files and writing them to the destination.
    Destination,
}

impl std::fmt::Display for RcpdType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Source => write!(f, "source"),
            Self::Destination => write!(f, "destination"),
        }
    }
}

/// Runtime statistics collected from a process: CPU time, memory usage, context switches and
/// page faults, each for the whole process (every thread).
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize, PartialEq, Eq)]
pub struct RuntimeStats {
    /// User-mode CPU time in milliseconds.
    pub cpu_time_user_ms: u64,
    /// Kernel-mode CPU time in milliseconds.
    pub cpu_time_kernel_ms: u64,
    /// Peak resident set size in bytes.
    pub peak_rss_bytes: u64,
    /// Times a thread gave up the CPU by itself, typically to wait for I/O.
    pub voluntary_context_switches: u64,
    /// Times the scheduler took the CPU away from a thread.
    pub involuntary_context_switches: u64,
    /// Page faults served without I/O.
    pub minor_page_faults: u64,
    /// Page faults that needed I/O.
    pub major_page_faults: u64,
}

/// Runtime stats collected from remote `rcpd` processes for display at the end of a remote copy.
#[derive(Debug, Default)]
pub struct RemoteRuntimeStats {
    /// Hostname of the source `rcpd` process.
    pub source_host: String,
    /// Process resource statistics reported by the source daemon.
    pub source_stats: RuntimeStats,
    /// Hostname of the destination `rcpd` process.
    pub dest_host: String,
    /// Process resource statistics reported by the destination daemon.
    pub dest_stats: RuntimeStats,
}

/// checks if a host string refers to the local machine.
/// returns true for `localhost`, `127.0.0.1`, `::1`, `[::1]`, or the actual hostname
#[must_use]
pub fn is_localhost(host: &str) -> bool {
    if host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "[::1]" {
        return true;
    }
    host::current().name.as_deref() == Some(host)
}

pub(crate) static PROGRESS: std::sync::LazyLock<progress::Progress> =
    std::sync::LazyLock::new(progress::Progress::new);
pub(crate) static PBAR: std::sync::LazyLock<indicatif::ProgressBar> =
    std::sync::LazyLock::new(indicatif::ProgressBar::new_spinner);
pub(crate) static REMOTE_RUNTIME_STATS: std::sync::LazyLock<
    std::sync::Mutex<Option<RemoteRuntimeStats>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(None));
static HISTOGRAM_LOGGER_CANCEL: std::sync::Mutex<Option<tokio::sync::watch::Sender<bool>>> =
    std::sync::Mutex::new(None);
static HISTOGRAM_LOGGER_HANDLE: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>> =
    std::sync::Mutex::new(None);

pub(crate) fn store_logger_cancel(tx: tokio::sync::watch::Sender<bool>) {
    *HISTOGRAM_LOGGER_CANCEL
        .lock()
        .expect("histogram logger cancel mutex poisoned") = Some(tx);
}

pub(crate) fn store_logger_handle(handle: tokio::task::JoinHandle<()>) {
    *HISTOGRAM_LOGGER_HANDLE
        .lock()
        .expect("histogram logger handle mutex poisoned") = Some(handle);
}

fn take_logger_handle() -> Option<tokio::task::JoinHandle<()>> {
    HISTOGRAM_LOGGER_HANDLE
        .lock()
        .expect("histogram logger handle mutex poisoned")
        .take()
}

fn signal_logger_cancel() {
    if let Some(tx) = HISTOGRAM_LOGGER_CANCEL
        .lock()
        .expect("histogram logger cancel mutex poisoned")
        .take()
        && let Err(err) = tx.send(true)
    {
        tracing::debug!("histogram-logger cancel send failed (already gone): {err:#}");
    }
}

/// Handle to the active [`progress::Progress`] counters (either the process-global instance or an
/// isolated task-scoped instance created via [`task_scope::scope_progress`]).
#[derive(Clone)]
pub struct ProgressRef(ProgressRefInner);

#[derive(Clone)]
enum ProgressRefInner {
    Global(&'static progress::Progress),
    Scoped(std::sync::Arc<progress::Progress>),
}

impl From<&'static progress::Progress> for ProgressRef {
    fn from(progress: &'static progress::Progress) -> Self {
        Self(ProgressRefInner::Global(progress))
    }
}

impl From<&'static std::sync::LazyLock<progress::Progress>> for ProgressRef {
    fn from(progress: &'static std::sync::LazyLock<progress::Progress>) -> Self {
        Self(ProgressRefInner::Global(progress))
    }
}

impl std::fmt::Debug for ProgressRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            ProgressRefInner::Global(_) => formatter.write_str("ProgressRef::Global(..)"),
            ProgressRefInner::Scoped(_) => formatter.write_str("ProgressRef::Scoped(..)"),
        }
    }
}

impl std::ops::Deref for ProgressRef {
    type Target = progress::Progress;

    fn deref(&self) -> &Self::Target {
        match &self.0 {
            ProgressRefInner::Global(progress) => progress,
            ProgressRefInner::Scoped(progress) => progress,
        }
    }
}

/// Returns the process-global [`progress::Progress`] counters, initializing them on first call.
#[must_use]
pub fn get_progress() -> &'static progress::Progress {
    &PROGRESS
}

/// Returns the active task-scoped [`progress::Progress`] if running inside
/// [`task_scope::scope_progress`], falling back to the process-global instance.
#[must_use]
pub fn current_progress() -> ProgressRef {
    match task_scope::scoped_progress() {
        Some(progress) => ProgressRef(ProgressRefInner::Scoped(progress)),
        None => ProgressRef(ProgressRefInner::Global(&PROGRESS)),
    }
}

/// Stores remote runtime stats for display at the end of a remote copy operation.
///
/// # Panics
///
/// Panics if the global remote runtime-stats mutex is poisoned.
pub fn set_remote_runtime_stats(stats: RemoteRuntimeStats) {
    *REMOTE_RUNTIME_STATS.lock().unwrap() = Some(stats);
}

struct ProgressTracker {
    lock_cvar: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    pbar_thread: Option<std::thread::JoinHandle<()>>,
}

/// User-facing progress output format selected by `--progress-type`.
#[derive(Copy, Clone, Debug, Default, clap::ValueEnum)]
pub enum ProgressType {
    /// Automatically pick an animated progress bar on interactive terminals or text updates otherwise.
    #[default]
    #[value(name = "auto", alias = "Auto")]
    Auto,
    /// Animated terminal spinner and live status block on stderr.
    #[value(name = "ProgressBar", alias = "progress-bar")]
    ProgressBar,
    /// Periodic plain-text status snapshots printed to stderr.
    #[value(name = "TextUpdates", alias = "text-updates")]
    TextUpdates,
    /// Emit cumulative copy and hard-link counters as JSON Lines on stderr.
    #[value(name = "json-lines")]
    JsonLines,
}

impl ProgressType {
    fn interactive(self) -> bool {
        matches!(self, Self::ProgressBar)
            || matches!(self, Self::Auto) && std::io::stderr().is_terminal()
    }
}

/// Progress reporting backend selected for a [`run`] invocation.
pub enum GeneralProgressType {
    /// Local tool progress rendered directly to stderr.
    User {
        /// Display format (`Auto`, `ProgressBar`, `TextUpdates`, or `JsonLines`).
        progress_type: ProgressType,
        /// Tool-specific printer selecting which counters to display.
        kind: progress::LocalProgressKind,
    },
    /// Remote daemon progress forwarded over the tracing channel to the master.
    Remote(tokio::sync::mpsc::UnboundedSender<remote_tracing::TracingMessage>),
    /// Master-side progress combining source and destination daemon snapshots.
    RemoteMaster {
        /// Display format for rendering aggregated remote progress.
        progress_type: ProgressType,
        /// Closure returning the latest combined remote progress snapshot.
        take_progress_snapshot: Box<dyn Fn() -> progress::RemoteProgress + Send + 'static>,
    },
}

impl std::fmt::Debug for GeneralProgressType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::User {
                progress_type,
                kind,
            } => write!(f, "User(progress_type: {progress_type:?}, kind: {kind:?})"),
            Self::Remote(_) => write!(f, "Remote(<sender>)"),
            Self::RemoteMaster { progress_type, .. } => {
                write!(
                    f,
                    "RemoteMaster(progress_type: {progress_type:?}, <function>)"
                )
            }
        }
    }
}

/// Progress reporting configuration passed into [`run`].
#[derive(Debug)]
pub struct ProgressSettings {
    /// Progress backend and display format.
    pub progress_type: GeneralProgressType,
    /// Optional human-readable delay between updates (parsed with `humantime`).
    pub progress_delay: Option<String>,
}

const NON_INTERACTIVE_PROGRESS_DELAY: std::time::Duration = std::time::Duration::from_secs(10);

fn report_periodically(
    lock: &std::sync::Mutex<bool>,
    cvar: &std::sync::Condvar,
    delay: std::time::Duration,
    mut report: impl FnMut() -> bool,
) {
    while report() {
        // shutdown may have happened before the reporter thread started
        let (done, _) = cvar
            .wait_timeout_while(lock.lock().unwrap(), delay, |done| !*done)
            .unwrap();
        if *done {
            break;
        }
    }
}

fn progress_bar(
    lock: &std::sync::Mutex<bool>,
    cvar: &std::sync::Condvar,
    delay_opt: Option<std::time::Duration>,
    kind: progress::LocalProgressKind,
) {
    let delay = delay_opt.unwrap_or(std::time::Duration::from_millis(200));
    PBAR.set_style(
        indicatif::ProgressStyle::with_template("{spinner:.cyan} {msg}")
            .unwrap()
            .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]),
    );
    let mut prog_printer = progress::make_local_printer(kind, &PROGRESS);
    report_periodically(lock, cvar, delay, || {
        PBAR.set_position(PBAR.position() + 1); // do we need to update?
        let mut msg = prog_printer.print().unwrap();
        msg.push_str(&observability::render_lines());
        msg.push_str(&render_panel_from_registry());
        PBAR.set_message(msg);
        true
    });
    PBAR.finish_and_clear();
}

fn get_datetime_prefix() -> String {
    chrono::Local::now()
        .format("%Y-%m-%dT%H:%M:%S%.3f%:z")
        .to_string()
}

fn text_updates(
    lock: &std::sync::Mutex<bool>,
    cvar: &std::sync::Condvar,
    delay_opt: Option<std::time::Duration>,
    kind: progress::LocalProgressKind,
) {
    let delay = delay_opt.unwrap_or(NON_INTERACTIVE_PROGRESS_DELAY);
    let mut prog_printer = progress::make_local_printer(kind, &PROGRESS);
    report_periodically(lock, cvar, delay, || {
        eprintln!("=======================");
        eprintln!(
            "{}\n--{}{}{}",
            get_datetime_prefix(),
            prog_printer.print().unwrap(),
            observability::render_lines(),
            render_panel_from_registry(),
        );
        true
    });
}

fn rcpd_updates(
    lock: &std::sync::Mutex<bool>,
    cvar: &std::sync::Condvar,
    delay_opt: Option<std::time::Duration>,
    sender: &tokio::sync::mpsc::UnboundedSender<remote_tracing::TracingMessage>,
) {
    tracing::debug!("Starting rcpd progress updates");
    let delay = delay_opt.unwrap_or(std::time::Duration::from_millis(200));
    report_periodically(lock, cvar, delay, || {
        if remote_tracing::send_progress_update(sender, &PROGRESS).is_err() {
            // channel closed, receiver is done
            tracing::debug!("Progress update channel closed, stopping progress updates");
            return false;
        }
        true
    });
}

fn remote_master_updates<F>(
    lock: &std::sync::Mutex<bool>,
    cvar: &std::sync::Condvar,
    delay_opt: Option<std::time::Duration>,
    take_progress_snapshot: F,
    progress_type: ProgressType,
) where
    F: Fn() -> progress::RemoteProgress + Send + 'static,
{
    if matches!(progress_type, ProgressType::JsonLines) {
        let report = || {
            take_progress_snapshot()
                .new_destination
                .is_none_or(|sample| sample.write_line().is_ok())
        };
        report_periodically(
            lock,
            cvar,
            delay_opt.unwrap_or(NON_INTERACTIVE_PROGRESS_DELAY),
            report,
        );
        // deliver a destination frame that arrived after the final tick
        report();
    } else if progress_type.interactive() {
        PBAR.set_style(
            indicatif::ProgressStyle::with_template("{spinner:.cyan} {msg}")
                .unwrap()
                .tick_strings(&["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]),
        );
        let delay = delay_opt.unwrap_or(std::time::Duration::from_millis(200));
        let mut printer = RcpdProgressPrinter::new();
        report_periodically(lock, cvar, delay, || {
            let progress_map = take_progress_snapshot().counters;
            let source_progress = &progress_map[RcpdType::Source];
            let destination_progress = &progress_map[RcpdType::Destination];
            PBAR.set_position(PBAR.position() + 1); // do we need to update?
            let mut msg = printer
                .print(source_progress, destination_progress)
                .unwrap();
            msg.push_str(&render_panel_from_registry());
            PBAR.set_message(msg);
            true
        });
        PBAR.finish_and_clear();
    } else {
        let delay = delay_opt.unwrap_or(NON_INTERACTIVE_PROGRESS_DELAY);
        let mut printer = RcpdProgressPrinter::new();
        report_periodically(lock, cvar, delay, || {
            let progress_map = take_progress_snapshot().counters;
            let source_progress = &progress_map[RcpdType::Source];
            let destination_progress = &progress_map[RcpdType::Destination];
            eprintln!("=======================");
            eprintln!(
                "{}\n--{}{}",
                get_datetime_prefix(),
                printer
                    .print(source_progress, destination_progress)
                    .unwrap(),
                render_panel_from_registry(),
            );
            true
        });
    }
}

impl ProgressTracker {
    fn new(progress_type: GeneralProgressType, delay_opt: Option<std::time::Duration>) -> Self {
        let lock_cvar =
            std::sync::Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let lock_cvar_clone = lock_cvar.clone();
        let pbar_thread = std::thread::spawn(move || {
            let (lock, cvar) = &*lock_cvar_clone;
            match progress_type {
                GeneralProgressType::Remote(sender) => {
                    rcpd_updates(lock, cvar, delay_opt, &sender);
                }
                GeneralProgressType::RemoteMaster {
                    progress_type,
                    take_progress_snapshot,
                } => {
                    remote_master_updates(
                        lock,
                        cvar,
                        delay_opt,
                        take_progress_snapshot,
                        progress_type,
                    );
                }
                GeneralProgressType::User {
                    progress_type,
                    kind,
                } => {
                    if matches!(progress_type, ProgressType::JsonLines) {
                        report_periodically(
                            lock,
                            cvar,
                            delay_opt.unwrap_or(NON_INTERACTIVE_PROGRESS_DELAY),
                            || {
                                progress::WorkProgress::observe(
                                    PROGRESS.files_copied.get(),
                                    PROGRESS.hard_links_created.get(),
                                )
                                .write_line()
                                .is_ok()
                            },
                        );
                    } else if progress_type.interactive() {
                        progress_bar(lock, cvar, delay_opt, kind);
                    } else {
                        text_updates(lock, cvar, delay_opt, kind);
                    }
                }
            }
        });
        Self {
            lock_cvar,
            pbar_thread: Some(pbar_thread),
        }
    }
}

impl Drop for ProgressTracker {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.lock_cvar;
        let mut is_done = lock.lock().unwrap();
        *is_done = true;
        cvar.notify_one();
        drop(is_done);
        if let Some(pbar_thread) = self.pbar_thread.take() {
            pbar_thread.join().unwrap();
        }
    }
}

/// Compares `src` and `dst` using the process-global progress tracker.
///
/// # Errors
///
/// Returns an error if reading metadata, traversing directories, comparing file contents, or
/// writing difference log entries fails.
pub async fn cmp(
    src: &std::path::Path,
    dst: &std::path::Path,
    log: &cmp::LogWriter,
    settings: &cmp::Settings,
) -> Result<cmp::Summary, anyhow::Error> {
    cmp::cmp(&PROGRESS, src, dst, log, settings).await
}

/// Copies `src` to `dst` within `session` using the process-global progress tracker.
///
/// # Errors
///
/// Returns [`copy::Error`] containing the partial copy summary if reading sources, creating
/// destination entries, transferring data, or preserving metadata fails.
pub async fn copy(
    session: &copy::CopySession,
    src: &std::path::Path,
    dst: &std::path::Path,
    settings: &copy::Settings,
    preserve: &preserve::Settings,
) -> Result<copy::Summary, copy::Error> {
    session
        .copy(&PROGRESS, src, dst, settings, preserve, false)
        .await
}

/// Execute an operand prepared before local batch dispatch.
///
/// # Errors
///
/// Returns [`copy::Error`] containing the partial copy summary if executing the prepared copy
/// fails.
pub async fn copy_prepared(
    prepared: copy::PreparedCopy,
    preserve: &preserve::Settings,
) -> Result<copy::Summary, copy::Error> {
    prepared.copy(&PROGRESS, preserve, false).await
}

/// Removes `path` recursively according to `settings` using the process-global progress tracker.
///
/// # Errors
///
/// Returns [`rm::Error`] containing the partial removal summary if traversing or unlinking
/// entries fails.
pub async fn rm(path: &std::path::Path, settings: &rm::Settings) -> Result<rm::Summary, rm::Error> {
    rm::rm(&PROGRESS, path, settings).await
}

/// Updates file mode bits under `path` according to `settings` using the process-global progress
/// tracker.
///
/// # Errors
///
/// Returns [`chmod::Error`] containing the partial summary if traversing entries or applying
/// permission changes fails.
pub async fn chmod(
    path: &std::path::Path,
    settings: &chmod::Settings,
) -> Result<chmod::Summary, chmod::Error> {
    chmod::chmod(&PROGRESS, path, settings).await
}

/// Hard-links `src` to `dst` (optionally updating against `update`) using the process-global
/// progress tracker.
///
/// # Errors
///
/// Returns [`link::Error`] containing the partial summary if determining the current working
/// directory or linking entries fails.
pub async fn link(
    src: &std::path::Path,
    dst: &std::path::Path,
    update: &Option<std::path::PathBuf>,
    settings: &link::Settings,
) -> Result<link::Summary, link::Error> {
    let cwd = std::env::current_dir()
        .with_context(|| "failed to get current working directory")
        .map_err(|err| link::Error::new(err, link::Summary::default()))?;
    link::link(&PROGRESS, &cwd, src, dst, update, settings, false).await
}

fn render_panel_from_registry() -> String {
    let entries = observability::registered_histograms();
    if entries.is_empty() {
        return String::new();
    }
    let snapshots: Vec<hdrhistogram::Histogram<u64>> = entries
        .iter()
        .map(|e| (*e.snapshot_rx.borrow()).clone())
        .collect();
    let units: Vec<histogram_panel::PanelUnit<'_>> = entries
        .iter()
        .zip(snapshots.iter())
        .map(|(e, snap)| histogram_panel::PanelUnit {
            label: e.label,
            histogram: snap,
            interval: e.interval,
        })
        .collect();
    histogram_panel::render_histogram_panel(&units)
}

/// Format one pre-tracing diagnostic, optionally as a machine-readable startup record.
#[must_use]
pub fn format_startup_diagnostic(prefix: Option<&str>, diagnostic: &str) -> String {
    let one_line = diagnostic
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    format!("{}{one_line}", prefix.unwrap_or_default())
}

fn print_startup_configuration_error(
    startup_error_prefix: Option<&str>,
    error: &impl std::fmt::Display,
) {
    eprintln!(
        "{}",
        format_startup_diagnostic(
            startup_error_prefix,
            &format!("Configuration error: {error:#}"),
        )
    );
}

/// Run an operation after startup, passing the endpoint admission installed for this runtime.
///
/// Setup failure reports its diagnostic without invoking the operation callback.
///
/// A failed operation reports its error unless `quiet`, and then the summary that its
/// [`RunError`] carries, if any: a summary that was asked for is printed whether or not the
/// error is.
///
/// # Panics
///
/// Panics if `progress` specifies a `progress_delay` string that cannot be parsed as a
/// `humantime` duration, or if the internal histogram-logger mutexes are poisoned.
#[instrument(skip(func))] // "func" is not Debug printable
#[expect(
    clippy::needless_pass_by_value,
    reason = "entry point takes all startup config structs uniformly by value"
)]
pub fn run<Fut, Summary, Error>(
    progress: Option<ProgressSettings>,
    output: OutputConfig,
    runtime_config: RuntimeConfig,
    throttle_config: ThrottleConfig,
    tracing_config: TracingConfig,
    func: impl FnOnce(EndpointAdmission) -> Fut,
) -> Option<Summary>
// we return an Option rather than a Result to indicate that callers of this function should NOT print the error
where
    Summary: std::fmt::Display + serde::Serialize + Send + 'static,
    Error: Into<RunError<Summary>> + Send + 'static,
    Fut: std::future::Future<Output = Result<Summary, Error>> + Send + 'static,
{
    // force initialization of PROGRESS to set start_time at the beginning of the run
    // (for remote master operations, PROGRESS is otherwise only accessed at the end in
    // print_runtime_stats(), leading to near-zero walltime)
    let _ = get_progress();
    let OutputConfig {
        quiet,
        verbose,
        startup_error_prefix,
        ..
    } = output;
    if let Err(error) = throttle_config.validate() {
        print_startup_configuration_error(startup_error_prefix, &error);
        return None;
    }
    if let Err(error) = tracing_config.validate() {
        print_startup_configuration_error(startup_error_prefix, &error);
        return None;
    }
    // tracing guards must outlive the runtime so chrome/flame traces flush
    // extract trace_identifier and dial9 config before install_tracing_subscriber consumes tracing_config
    let trace_identifier = tracing_config.trace_identifier.clone();
    let dial9_config = tracing_config.dial9.clone();
    if let Err(error) =
        runtime_setup::validate_histogram_log_target(&throttle_config, &trace_identifier)
    {
        print_startup_configuration_error(startup_error_prefix, &error);
        return None;
    }
    let tracing_guards =
        match runtime_setup::install_tracing_subscriber(quiet, verbose, tracing_config) {
            Ok(guards) => guards,
            Err(error) => {
                print_startup_configuration_error(startup_error_prefix, &error);
                return None;
            }
        };
    if let Some(warning) = throttle_config.deprecated_max_open_files_warning() {
        tracing::warn!(target: NOTICE_TARGET, "{warning}");
    }
    let (res, json_summary) = {
        let built = match runtime_setup::build_tokio_runtime(
            &runtime_config,
            &throttle_config,
            dial9_config.as_ref(),
            &trace_identifier,
        ) {
            Ok(built) => built,
            Err(error) => {
                print_startup_configuration_error(startup_error_prefix, &error);
                return None;
            }
        };
        let admission = built.admission();
        runtime_setup::spawn_throttle_replenishers(
            built.runtime(),
            &throttle_config,
            &trace_identifier,
        );
        let res = {
            let _progress_tracker = progress.map(|settings| {
                tracing::debug!("Requesting progress updates {settings:?}");
                let delay = settings.progress_delay.map(|delay_str| {
                    humantime::parse_duration(&delay_str)
                        .expect("Couldn't parse duration out of --progress-delay")
                });
                ProgressTracker::new(settings.progress_type, delay)
            });
            let scope = timing_scope!("operation");
            let result = built.block_on(func(admission));
            scope.finish();
            result.map_err(Into::<RunError<Summary>>::into)
        };
        // one object: the counters, and the statistics that text prints below. It is built
        // here, where text is printed, and written as the last thing this function does, so
        // that nothing logged while the run winds down can follow it on stdout.
        let json_summary = report_run_result(&res, output);
        // Signal the histogram logger to exit cleanly so its final
        // snapshot is written before the runtime drops and aborts it.
        // No-op when histograms are disabled.
        signal_logger_cancel();
        if let Some(handle) = take_logger_handle() {
            // Bound the wait so a stuck logger can't hang shutdown — 1s is
            // generous: the logger only does a snapshot+flush on cancel.
            let _ = built.runtime().block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(1), handle).await
            });
        }
        // Bounded shutdown instead of a plain drop, which WAITS for every running blocking-pool
        // closure. A blocking syscall parked on dead media (an NFS readdir that never returns, the
        // stdin watchdog's read(2) that only unblocks when sshd notices) would otherwise keep the
        // process alive indefinitely after the operation itself already failed and reported.
        // Async tasks are still dropped normally — destructors (reused-directory ACL rollbacks
        // included) run before the wait begins; only stuck blocking threads are abandoned to
        // process exit once the deadline passes. Any active dial9 session flushes and seals
        // right after the runtime stops.
        built.shutdown_timeout(std::time::Duration::from_secs(10));
        (res, json_summary)
    };
    // Clear process-wide state so a second `run()` in the same process
    // starts on a clean slate. Without this, a later run inherits the
    // previous auto-meta sample sink and ops-in-flight cap, and its
    // probes acquire against stale limits even when auto_meta is off.
    reset_process_throttle_state();
    if let Err(error) = tracing_guards.finish() {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "Failed to write scoped timings: {error:#}"
        );
        return None;
    }
    if let Some(json_summary) = json_summary {
        println!("{json_summary}");
    }
    res.ok()
}

/// Formats and prints the final run outcome according to `output`, returning any JSON summary to
/// emit on stdout after teardown finishes.
fn report_run_result<Summary>(
    res: &Result<Summary, RunError<Summary>>,
    output: OutputConfig,
) -> Option<serde_json::Value>
where
    Summary: std::fmt::Display + serde::Serialize,
{
    let OutputConfig {
        quiet,
        verbose,
        print_summary,
        format,
        result_output,
        ..
    } = output;
    let mut json_summary = None;
    match result_output {
        ResultOutput::Stdout => {
            match res {
                Ok(summary) => {
                    if print_summary || verbose > 0 {
                        match format {
                            OutputFormat::Text => println!("{summary}"),
                            OutputFormat::Json => {
                                json_summary = Some(runtime_setup::json_summary(summary));
                            }
                        }
                    }
                }
                Err(failure) => {
                    // --quiet hides the error and nothing else: a summary that was asked
                    // for follows it, or stands alone
                    if !quiet {
                        println!("{:?}", failure.error);
                    }
                    if let Some(summary) = &failure.summary {
                        if !quiet {
                            println!();
                        }
                        println!("{summary}");
                    }
                }
            }
            // a run that failed reports in text, statistics included, whatever the format
            if (print_summary || verbose > 0) && json_summary.is_none() {
                runtime_setup::print_runtime_stats();
            }
        }
        ResultOutput::StderrErrorsOnly => {
            if let Err(failure) = res
                && !quiet
            {
                // ignore broken pipe if the parent SSH channel already closed stderr during teardown
                use std::io::Write;
                let _ = writeln!(std::io::stderr(), "{:?}", failure.error);
            }
        }
    }
    json_summary
}

/// Reset process-wide throttle + congestion state to its pre-`run()`
/// defaults. Called by [`run`] on exit so callers that invoke it more
/// than once in a single process (library users, integration tests
/// outside this crate) aren't affected by the previous invocation's
/// decisions.
fn reset_process_throttle_state() {
    congestion::clear_sample_sink();
    observability::clear();
    for &side in &throttle::Side::ALL {
        for &op in &throttle::MetadataOp::ALL {
            throttle::set_max_ops_in_flight(throttle::Resource::meta(side, op), 0);
        }
    }
    throttle::disable_ops_throttle();
    // without these resets, a second run() in the same process inherits the previous run's
    // file-admission caps and iops-throttle. `None` disables the admission semaphores, so the next
    // run sees a clean slate and can either configure a fresh value or leave admission unlimited.
    throttle::set_admission_limits(None);
    throttle::init_iops_tokens(0);
}
