//! Configuration types for runtime and execution settings

use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;

/// Lower bound for the automatic `--max-files-in-flight` default derived from available CPU
/// parallelism.
pub const MIN_DEFAULT_FILES_IN_FLIGHT: usize = 4;

/// User-configured ceiling on concurrent file-like operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum ConcurrencyLimit {
    /// No user-imposed ceiling (internal descriptor safety ceilings may still apply).
    Unlimited,
    /// Finite ceiling on concurrent file-like operations.
    Limited(std::num::NonZeroUsize),
}

impl ConcurrencyLimit {
    /// Returns the stricter (smaller) of `self` and `other`.
    #[must_use]
    pub fn meet(self, other: Self) -> Self {
        match (self, other) {
            (Self::Unlimited, limit) | (limit, Self::Unlimited) => limit,
            (Self::Limited(left), Self::Limited(right)) => {
                Self::Limited(std::cmp::min(left, right))
            }
        }
    }
}

impl std::fmt::Display for ConcurrencyLimit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unlimited => formatter.write_str("unlimited"),
            Self::Limited(value) => value.fmt(formatter),
        }
    }
}

/// Origin of a [`ResolvedFilesInFlight`] concurrency ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilesInFlightSource {
    /// Derived automatically from available CPU parallelism with floor [`MIN_DEFAULT_FILES_IN_FLIGHT`].
    Automatic,
    /// Provided explicitly via `--max-files-in-flight`.
    Explicit,
    /// Provided via the deprecated `--max-open-files` alias.
    DeprecatedMaxOpenFiles,
}

/// Effective file-like concurrency limit together with how it was selected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResolvedFilesInFlight {
    limit: ConcurrencyLimit,
    source: FilesInFlightSource,
    warn_deprecated_max_open_files: bool,
}

fn default_files_in_flight_from(available: Option<NonZeroUsize>) -> NonZeroUsize {
    let available = available.map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(available.max(MIN_DEFAULT_FILES_IN_FLIGHT))
        .expect("the minimum files-in-flight value is nonzero")
}

fn default_files_in_flight() -> NonZeroUsize {
    default_files_in_flight_from(crate::host::current().cpus)
}

impl ResolvedFilesInFlight {
    /// Computes the automatic concurrency limit from the current host's available CPU parallelism.
    #[must_use]
    pub fn automatic() -> Self {
        Self::automatic_with(default_files_in_flight())
    }

    /// Constructs an automatic concurrency limit with a precomputed finite value.
    #[must_use]
    pub const fn automatic_with(value: NonZeroUsize) -> Self {
        Self {
            limit: ConcurrencyLimit::Limited(value),
            source: FilesInFlightSource::Automatic,
            warn_deprecated_max_open_files: false,
        }
    }

    /// Constructs an explicit finite concurrency limit.
    #[must_use]
    pub const fn explicit(value: NonZeroUsize) -> Self {
        Self::explicit_limit(ConcurrencyLimit::Limited(value))
    }

    /// Constructs an explicit concurrency limit from a [`ConcurrencyLimit`].
    #[must_use]
    pub const fn explicit_limit(limit: ConcurrencyLimit) -> Self {
        Self {
            limit,
            source: FilesInFlightSource::Explicit,
            warn_deprecated_max_open_files: false,
        }
    }

    /// Constructs an explicit unlimited concurrency limit.
    #[must_use]
    pub const fn unlimited() -> Self {
        Self::explicit_limit(ConcurrencyLimit::Unlimited)
    }

    /// Constructs a limit from the deprecated `--max-open-files` flag (`0` means unlimited),
    /// enabling a deprecation warning.
    #[must_use]
    pub fn legacy(value: usize) -> Self {
        Self::legacy_with_warning(value, true)
    }

    /// Constructs a legacy `--max-open-files` limit forwarded to a child daemon without
    /// repeating the deprecation warning.
    #[must_use]
    pub fn forwarded_legacy(value: usize) -> Self {
        Self::legacy_with_warning(value, false)
    }

    fn legacy_with_warning(value: usize, warn_deprecated_max_open_files: bool) -> Self {
        Self {
            limit: NonZeroUsize::new(value)
                .map_or(ConcurrencyLimit::Unlimited, ConcurrencyLimit::Limited),
            source: FilesInFlightSource::DeprecatedMaxOpenFiles,
            warn_deprecated_max_open_files,
        }
    }

    /// Returns the resolved [`ConcurrencyLimit`].
    #[must_use]
    pub const fn limit(self) -> ConcurrencyLimit {
        self.limit
    }

    /// Returns the [`FilesInFlightSource`] indicating how this limit was chosen.
    #[must_use]
    pub const fn source(self) -> FilesInFlightSource {
        self.source
    }
}

/// Dry-run mode for previewing operations without executing them
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum, Serialize, Deserialize)]
pub enum DryRunMode {
    /// show only what would be copied/linked/removed
    #[value(name = "brief")]
    Brief,
    /// also show skipped files
    #[value(name = "all")]
    All,
    /// show skipped files with the pattern that caused the skip
    #[value(name = "explain")]
    Explain,
}

/// Runtime configuration for tokio and thread pools
#[derive(Debug, Clone, Copy, Default)]
pub struct RuntimeConfig {
    /// Number of worker threads (0 = number of CPU cores)
    pub max_workers: usize,
    /// Number of blocking threads (0 = tokio default of 512)
    pub max_blocking_threads: usize,
}

/// Tunables for the adaptive metadata-throttle control loop.
///
/// Populated from CLI flags when `--auto-meta-throttle` is set; otherwise
/// this field is `None` on [`ThrottleConfig`] and the control loop is not
/// spawned. Serializable so that `rcp` can propagate the settings to
/// remote `rcpd` processes over the control channel.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct AutoMetaThrottleConfig {
    /// Starting concurrency window (`cwnd`) before the first control tick.
    pub initial_cwnd: u32,
    /// Minimum concurrency window floor below which `cwnd` cannot shrink.
    pub min_cwnd: u32,
    /// Maximum concurrency window ceiling on adaptive growth.
    pub max_cwnd: u32,
    /// Latency ratio (`current / baseline`) threshold below which `cwnd` grows.
    pub alpha: f64,
    /// Latency ratio (`current / baseline`) threshold above which `cwnd` shrinks.
    pub beta: f64,
    /// Additive increment applied to `cwnd` on each under-shoot tick.
    pub increase_step: u32,
    /// Additive decrement applied to `cwnd` on each over-shoot tick.
    pub decrease_step: u32,
    /// Percentile (in `[0.0, 1.0)`) applied to the long-horizon window
    /// to derive the baseline statistic. Must be `<= current_percentile`.
    pub baseline_percentile: f64,
    /// Percentile (in `[0.0, 1.0)`) applied to the short-horizon window
    /// to derive the current statistic. Must be `>= baseline_percentile`.
    pub current_percentile: f64,
    /// Long-horizon window age. Drives the baseline statistic.
    pub long_window: std::time::Duration,
    /// Short-horizon window age. Drives the current statistic.
    pub short_window: std::time::Duration,
    /// Interval between adaptive control-loop evaluation ticks.
    pub tick_interval: std::time::Duration,
}

/// Descriptor admission appropriate to the work performed by this process.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub enum AdmissionPolicy {
    /// Local tool process without remote data streams or SSH tunnels.
    #[default]
    Local,
    /// Jointly reserve leaf, directory, socket, and optional 3-host SSH tunnel capacity for a
    /// remote endpoint.
    Remote {
        /// Maximum concurrent TCP data streams reserved for the transfer.
        streams: std::num::NonZeroUsize,
        /// Maximum pending destination accept/transfer slots reserved for the endpoint.
        pending: std::num::NonZeroUsize,
        /// Number of destination-owned direct SSH tunnel processes requested for 3-host SSH/auto
        /// transfers (0 for source daemons, direct TCP, same-host, and 2-host transfers).
        ssh_tunnels: usize,
    },
}

/// Throttling configuration for resource control
#[derive(Debug, Clone)]
pub struct ThrottleConfig {
    /// User-selected ceiling for file-like work, including its source for compatibility warnings.
    pub files_in_flight: ResolvedFilesInFlight,
    /// Whether this process performs file work governed by `files_in_flight`.
    pub apply_files_in_flight: bool,
    /// The operation-specific descriptor ownership model used during runtime setup.
    pub admission_policy: AdmissionPolicy,
    /// Operations per second throttle (0 = no throttle)
    pub ops_throttle: usize,
    /// I/O operations per second throttle (0 = no throttle)
    pub iops_throttle: usize,
    /// Chunk size for I/O operations (bytes)
    pub chunk_size: u64,
    /// Adaptive metadata-ops throttle, if enabled via `--auto-meta-throttle`.
    pub auto_meta: Option<AutoMetaThrottleConfig>,
    /// Enables in-memory HDR histograms for the auto-meta probes (live
    /// display panel + driver for the optional log file). Implied by
    /// `histogram_log_path.is_some()`.
    pub histogram_enabled: bool,
    /// When set, the auto-meta histogram logger appends a binary record
    /// stream to this path on each snapshot tick. See
    /// `docs/congestion_control.md` for the format.
    pub histogram_log_path: Option<std::path::PathBuf>,
    /// Snapshot cadence for the histogram logger. Drives both the live
    /// panel and the log file. Range `[100ms, 60s]`.
    pub histogram_interval: std::time::Duration,
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        Self {
            files_in_flight: ResolvedFilesInFlight::automatic(),
            apply_files_in_flight: true,
            admission_policy: AdmissionPolicy::Local,
            ops_throttle: 0,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: None,
            histogram_enabled: false,
            histogram_log_path: None,
            histogram_interval: std::time::Duration::from_secs(1),
        }
    }
}

/// Minimum static `--ops-throttle` when `--auto-meta-throttle` is on.
///
/// Auto-meta forces the ops-throttle to a fixed 100ms replenish interval
/// so the adapter's `Decision::rate_per_sec` → tokens-per-interval
/// conversion is always correct. That means the per-interval token count
/// is `rate / 10` and rounds to zero for rates below 10 ops/sec — which
/// would silently pause the gate after the initial drain. Reject the
/// combination explicitly so the user hits a clear error instead of
/// mysterious quiescence.
pub const AUTO_META_MIN_OPS_THROTTLE: usize = 10;

impl ThrottleConfig {
    /// Returns a deprecation notice when the limit came directly from `--max-open-files`.
    #[must_use]
    pub fn deprecated_max_open_files_warning(&self) -> Option<&'static str> {
        if !self.files_in_flight.warn_deprecated_max_open_files {
            return None;
        }
        match self.files_in_flight.limit() {
            ConcurrencyLimit::Unlimited => Some(
                "--max-open-files=0 is deprecated; use --max-files-in-flight=unlimited instead. It removes the user ceiling but no longer disables descriptor safety.",
            ),
            ConcurrencyLimit::Limited(_) => {
                Some("--max-open-files is deprecated; use --max-files-in-flight instead.")
            }
        }
    }
    /// Validates throttling, adaptive metadata-throttle, and histogram settings.
    ///
    /// # Errors
    ///
    /// Returns a descriptive error string if `iops_throttle` lacks `chunk_size`, if any
    /// `auto_meta` parameter violates its ordering or range invariants, if `ops_throttle` is
    /// incompatible with `auto_meta`, or if histogram logging is enabled with an out-of-range
    /// interval or an unwritable target directory.
    pub fn validate(&self) -> Result<(), String> {
        if self.iops_throttle > 0 && self.chunk_size == 0 {
            return Err("chunk_size must be specified when using iops_throttle".to_string());
        }
        if let Some(auto) = &self.auto_meta {
            self.validate_auto_meta(auto)?;
        }
        self.validate_histogram()?;
        Ok(())
    }
    fn validate_auto_meta(&self, auto: &AutoMetaThrottleConfig) -> Result<(), String> {
        if auto.max_cwnd == 0 {
            return Err("auto-meta-max-cwnd must be > 0".to_string());
        }
        if auto.min_cwnd == 0 {
            return Err("auto-meta-min-cwnd must be >= 1".to_string());
        }
        if auto.min_cwnd > auto.max_cwnd {
            return Err("auto-meta-min-cwnd must be <= auto-meta-max-cwnd".to_string());
        }
        if !(0.0..1.0).contains(&auto.baseline_percentile) {
            return Err("auto-meta-baseline-percentile must be in [0.0, 1.0)".to_string());
        }
        if !(0.0..1.0).contains(&auto.current_percentile) {
            return Err("auto-meta-current-percentile must be in [0.0, 1.0)".to_string());
        }
        if auto.baseline_percentile > auto.current_percentile {
            return Err(
                "auto-meta-baseline-percentile must be <= auto-meta-current-percentile".to_string(),
            );
        }
        // alpha and beta gate the ratio = current / baseline:
        // ratio < alpha → grow, ratio > beta → shrink. The only
        // hard invariant is `0 < alpha < beta`. The "natural" placement
        // of alpha and beta relative to 1.0 depends on the percentile
        // pair: matched percentiles produce a steady-state ratio
        // near 1.0, while cross percentiles produce a steady-state
        // ratio above 1.0 set by the inter-quantile spread of the
        // latency distribution. Either case may want alpha below or
        // above 1.0 depending on whether the operator wants the
        // controller to actively probe past the knee or sit passively
        // until queueing crosses the beta threshold.
        if !auto.alpha.is_finite() || auto.alpha <= 0.0 {
            return Err("auto-meta-alpha must be a finite value > 0".to_string());
        }
        if !auto.beta.is_finite() || auto.beta <= 0.0 {
            return Err("auto-meta-beta must be a finite value > 0".to_string());
        }
        if auto.alpha >= auto.beta {
            return Err("auto-meta-alpha must be < auto-meta-beta".to_string());
        }
        if auto.tick_interval.is_zero() {
            return Err("auto-meta-tick-interval must be > 0".to_string());
        }
        if auto.long_window.is_zero() {
            return Err("auto-meta-long-window must be > 0".to_string());
        }
        if auto.short_window.is_zero() {
            return Err("auto-meta-short-window must be > 0".to_string());
        }
        if auto.short_window >= auto.long_window {
            return Err("auto-meta-short-window must be < auto-meta-long-window".to_string());
        }
        if self.ops_throttle > 0 && self.ops_throttle < AUTO_META_MIN_OPS_THROTTLE {
            return Err(format!(
                "--auto-meta-throttle is incompatible with --ops-throttle={} \
                 (auto-meta uses a fixed 100ms replenish interval; rates below \
                 {} ops/sec round to zero tokens per interval and would pause \
                 the throttle after the initial token). Either raise ops-throttle \
                 to >= {} or drop --auto-meta-throttle to get the legacy adaptive \
                 interval.",
                self.ops_throttle, AUTO_META_MIN_OPS_THROTTLE, AUTO_META_MIN_OPS_THROTTLE,
            ));
        }
        Ok(())
    }
    fn validate_histogram(&self) -> Result<(), String> {
        let histogram_active = self.histogram_enabled || self.histogram_log_path.is_some();
        if histogram_active && self.auto_meta.is_none() {
            return Err(
                "--auto-meta-histogram and --auto-meta-histogram-log require \
                 --auto-meta-throttle to be enabled"
                    .into(),
            );
        }
        if !histogram_active {
            return Ok(());
        }
        let min = std::time::Duration::from_millis(100);
        let max = std::time::Duration::from_mins(1);
        if self.histogram_interval < min || self.histogram_interval > max {
            return Err(format!(
                "--auto-meta-histogram-interval must be in [{}ms, {}s]",
                min.as_millis(),
                max.as_secs(),
            ));
        }
        if let Some(path) = &self.histogram_log_path {
            // Path::parent() of "foo.hdr" returns Some("") — empty path,
            // not None. Treat that the same as None (i.e. current dir).
            let parent = match path.parent() {
                Some(p) if p.as_os_str().is_empty() => std::path::Path::new("."),
                Some(p) => p,
                None => std::path::Path::new("."),
            };
            if !parent.exists() {
                return Err(format!(
                    "--auto-meta-histogram-log parent directory does not exist: {parent:?}",
                ));
            }
            if !parent.is_dir() {
                return Err(format!(
                    "--auto-meta-histogram-log parent is not a directory: {parent:?}",
                ));
            }
            // Probe writability: try to create a tiny temp file in the parent.
            // We don't pre-create the actual log file because the spawn step
            // adds a trace-identifier suffix.
            //
            // Use create_new (O_EXCL) and a random suffix so:
            //   1. a pre-created symlink with the predictable probe name
            //      can't redirect the create to an attacker-chosen path, and
            //   2. two concurrent validations never collide on the probe name.
            let suffix: u64 = rand::random();
            let probe = parent.join(format!(
                ".rcp-auto-meta-probe-{}-{:016x}",
                std::process::id(),
                suffix,
            ));
            match std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&probe)
            {
                Ok(_) => {
                    let _ = std::fs::remove_file(&probe);
                }
                Err(err) => {
                    return Err(format!(
                        "--auto-meta-histogram-log parent {parent:?} is not writable: {err:#}",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// How a tool prints what it reports at the end of a run.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum OutputFormat {
    /// Human-readable text
    #[default]
    Text,
    /// JSON: exact numbers, one object per line
    Json,
}

/// Where `common::run` writes final summaries, errors, and runtime statistics.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum ResultOutput {
    /// Print summaries, errors, and runtime statistics to stdout (default for CLI tools).
    #[default]
    Stdout,
    /// Never write to stdout (used by `rcpd`, which owns stdout for framed SSH protocol I/O);
    /// print fatal errors to stderr instead.
    StderrErrorsOnly,
}

/// Output and logging configuration
#[derive(Debug, Clone, Copy, Default)]
pub struct OutputConfig {
    /// Suppress error output
    pub quiet: bool,
    /// Verbosity level: 0=ERROR, 1=INFO, 2=DEBUG, 3=TRACE
    pub verbose: u8,
    /// Print summary statistics at the end
    pub print_summary: bool,
    /// Format of the summary. As JSON it is one object that also holds the wall time and the
    /// process statistics, which the text format prints after the summary.
    pub format: OutputFormat,
    /// Prefix pre-tracing configuration failures with a machine-readable startup record.
    pub startup_error_prefix: Option<&'static str>,
    /// Where final summaries, errors, and runtime statistics are written.
    pub result_output: ResultOutput,
}

/// Warnings and adjustments for dry-run mode.
///
/// When dry-run is active, progress is suppressed (it interferes with stdout
/// output) and `--summary` is suppressed unless `-v` is also active (verbose
/// independently enables summary in `common::run()`). This struct collects
/// warnings about the suppressed flags to print after the operation completes.
#[derive(Debug)]
pub struct DryRunWarnings {
    warnings: Vec<String>,
}
impl DryRunWarnings {
    /// Build dry-run warnings based on which flags were specified.
    ///
    /// `has_progress` — whether any progress flags were specified.
    /// `has_summary` — whether --summary was specified.
    /// `verbose` — verbosity level; when > 0 summary is printed by `common::run()`
    ///   regardless of `print_summary`, so we skip the "ignored" warning.
    /// `has_overwrite` — whether --overwrite was specified (not applicable to rrm).
    /// `has_filters` — whether --include/--exclude/--filter-file was specified.
    /// `has_destination` — true for rcp/rlink (copy/link to destination), false for rrm.
    /// `has_ignore_existing` — whether --ignore-existing was specified (checks destination state).
    #[must_use]
    #[expect(
        clippy::fn_params_excessive_bools,
        reason = "public CLI flag-combination constructor called by rcp/rlink/rrm/rchm"
    )]
    pub fn new(
        has_progress: bool,
        has_summary: bool,
        verbose: u8,
        has_overwrite: bool,
        has_filters: bool,
        has_destination: bool,
        has_ignore_existing: bool,
    ) -> Self {
        let mut warnings = Vec::new();
        if has_progress {
            warnings.push("dry-run: --progress was ignored".to_string());
        }
        if has_summary && verbose == 0 {
            warnings.push("dry-run: --summary was ignored".to_string());
        }
        if has_overwrite {
            warnings.push(
                "dry-run: --overwrite was ignored; dry-run does not evaluate overwrite decisions"
                    .to_string(),
            );
        }
        if !has_filters && !has_ignore_existing {
            if has_destination {
                warnings.push(
                    "dry-run: no filtering specified. dry-run is primarily useful to preview \
                     --include/--exclude/--filter-file filtering; it does not check whether \
                     files already exist at the destination."
                        .to_string(),
                );
            } else {
                warnings.push(
                    "dry-run: no filtering specified. dry-run is primarily useful to preview \
                     --include/--exclude/--filter-file filtering."
                        .to_string(),
                );
            }
        }
        Self { warnings }
    }
    /// Print all collected warnings to stderr.
    pub fn print(&self) {
        for warning in &self.warnings {
            eprintln!("{warning}");
        }
    }
}
/// Tracing configuration for debugging and profiling
#[derive(Debug)]
pub struct TracingConfig {
    /// Remote tracing layer for distributed tracing
    pub remote_layer: Option<crate::remote_tracing::RemoteTracingLayer>,
    /// Debug log file path
    pub debug_log_file: Option<String>,
    /// Chrome trace output prefix (produces JSON viewable in Perfetto UI)
    pub chrome_trace_prefix: Option<String>,
    /// Elapsed timing summary output prefix.
    pub timings_prefix: Option<String>,
    /// Include detailed per-file timing scopes.
    pub timings_detail: bool,
    /// Flamegraph output prefix (produces folded stacks for inferno)
    pub flamegraph_prefix: Option<String>,
    /// Identifier for trace filenames (e.g., "rcp-master", "rcpd-source", "rcpd-destination")
    pub trace_identifier: String,
    /// Log level for profiling layers (chrome trace, flamegraph, dial9 `tracing` scope)
    /// Defaults to "trace" when profiling is enabled
    pub profile_level: Option<String>,
    /// Enable tokio-console for live async debugging
    pub tokio_console: bool,
    /// Port for tokio-console server (default: 6669)
    pub tokio_console_port: Option<u16>,
    /// Optional `dial9` runtime telemetry configuration (enabled by `--dial9-trace`)
    pub dial9: Option<crate::dial9_telemetry::Dial9Config>,
}

impl TracingConfig {
    /// Minimal tracing config for the simple local-only tools (`rrm`, `rchm`, `rcmp`, `rlink`,
    /// `filegen`): no remote layer, no profiling, no tokio-console — only the trace identifier
    /// varies between them.
    #[must_use]
    pub fn local(trace_identifier: &str) -> Self {
        Self {
            remote_layer: None,
            debug_log_file: None,
            chrome_trace_prefix: None,
            timings_prefix: None,
            timings_detail: false,
            flamegraph_prefix: None,
            trace_identifier: trace_identifier.to_string(),
            profile_level: None,
            tokio_console: false,
            tokio_console_port: None,
            dial9: None,
        }
    }

    /// Validate tracing configuration invariants before installing subscribers or runtimes.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if let Some(dial9) = &self.dial9 {
            dial9.validate()?;
        }
        Ok(())
    }
}

impl Default for TracingConfig {
    fn default() -> Self {
        Self {
            remote_layer: None,
            debug_log_file: None,
            chrome_trace_prefix: None,
            timings_prefix: None,
            timings_detail: false,
            flamegraph_prefix: None,
            trace_identifier: "unknown".to_string(),
            profile_level: None,
            tokio_console: false,
            tokio_console_port: None,
            dial9: None,
        }
    }
}

#[cfg(test)]
mod files_in_flight_policy_tests {
    use super::*;

    #[test]
    fn limit_meet_uses_the_lower_finite_value() {
        let four = ConcurrencyLimit::Limited(NonZeroUsize::new(4).unwrap());
        let eight = ConcurrencyLimit::Limited(NonZeroUsize::new(8).unwrap());
        assert_eq!(four.meet(eight), four);
        assert_eq!(ConcurrencyLimit::Unlimited.meet(eight), eight);
        assert_eq!(eight.meet(ConcurrencyLimit::Unlimited), eight);
        assert_eq!(
            ConcurrencyLimit::Unlimited.meet(ConcurrencyLimit::Unlimited),
            ConcurrencyLimit::Unlimited,
        );
    }

    #[test]
    fn concurrency_limit_display_is_operator_friendly() {
        let eight = ConcurrencyLimit::Limited(NonZeroUsize::new(8).unwrap());
        assert_eq!(eight.to_string(), "8");
        assert_eq!(ConcurrencyLimit::Unlimited.to_string(), "unlimited");
    }

    #[test]
    fn explicit_unlimited_file_ceiling_removes_only_the_user_cap() {
        let limit = ResolvedFilesInFlight::unlimited();
        assert_eq!(limit.limit(), ConcurrencyLimit::Unlimited);
        assert_eq!(limit.source(), FilesInFlightSource::Explicit);
    }

    #[test]
    fn automatic_files_in_flight_has_a_floor_of_four() {
        assert_eq!(default_files_in_flight_from(None).get(), 4);
        assert_eq!(default_files_in_flight_from(NonZeroUsize::new(2)).get(), 4);
        assert_eq!(default_files_in_flight_from(NonZeroUsize::new(4)).get(), 4);
        assert_eq!(
            default_files_in_flight_from(NonZeroUsize::new(12)).get(),
            12
        );
    }

    #[test]
    fn automatic_files_in_flight_follows_this_hosts_parallelism() {
        let cpus = std::thread::available_parallelism().unwrap().get();
        let limit = ResolvedFilesInFlight::automatic();
        assert_eq!(
            limit.limit(),
            ConcurrencyLimit::Limited(NonZeroUsize::new(cpus.max(4)).unwrap())
        );
        assert_eq!(limit.source(), FilesInFlightSource::Automatic);
    }

    #[test]
    fn injected_automatic_file_limit_retains_automatic_provenance() {
        let limit = ResolvedFilesInFlight::automatic_with(NonZeroUsize::new(12).unwrap());
        assert_eq!(
            limit.limit(),
            ConcurrencyLimit::Limited(NonZeroUsize::new(12).unwrap())
        );
        assert_eq!(limit.source(), FilesInFlightSource::Automatic);
    }

    #[test]
    fn forwarded_legacy_finite_retains_origin_without_a_duplicate_warning() {
        let files_in_flight = ResolvedFilesInFlight::forwarded_legacy(7);
        let throttle = ThrottleConfig {
            files_in_flight,
            ..ThrottleConfig::default()
        };
        assert_eq!(
            files_in_flight.limit(),
            ConcurrencyLimit::Limited(NonZeroUsize::new(7).unwrap())
        );
        assert_eq!(
            files_in_flight.source(),
            FilesInFlightSource::DeprecatedMaxOpenFiles
        );
        assert_eq!(throttle.deprecated_max_open_files_warning(), None);
    }

    #[test]
    fn forwarded_legacy_unlimited_retains_origin_without_a_duplicate_warning() {
        let files_in_flight = ResolvedFilesInFlight::forwarded_legacy(0);
        let throttle = ThrottleConfig {
            files_in_flight,
            ..ThrottleConfig::default()
        };
        assert_eq!(files_in_flight.limit(), ConcurrencyLimit::Unlimited);
        assert_eq!(
            files_in_flight.source(),
            FilesInFlightSource::DeprecatedMaxOpenFiles
        );
        assert_eq!(throttle.deprecated_max_open_files_warning(), None);
    }
}

#[cfg(test)]
mod auto_meta_validation_tests {
    use super::*;

    fn valid_auto_meta() -> AutoMetaThrottleConfig {
        AutoMetaThrottleConfig {
            initial_cwnd: 1,
            min_cwnd: 1,
            max_cwnd: 4096,
            alpha: 1.3,
            beta: 1.8,
            increase_step: 1,
            decrease_step: 1,
            baseline_percentile: 0.1,
            current_percentile: 0.5,
            long_window: std::time::Duration::from_secs(10),
            short_window: std::time::Duration::from_secs(1),
            tick_interval: std::time::Duration::from_millis(50),
        }
    }

    fn config_with(auto: AutoMetaThrottleConfig) -> ThrottleConfig {
        ThrottleConfig {
            files_in_flight: ResolvedFilesInFlight::automatic(),
            apply_files_in_flight: true,
            admission_policy: AdmissionPolicy::Local,
            ops_throttle: 0,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: Some(auto),
            histogram_enabled: false,
            histogram_log_path: None,
            histogram_interval: std::time::Duration::from_secs(1),
        }
    }

    #[test]
    fn defaults_validate() {
        assert!(config_with(valid_auto_meta()).validate().is_ok());
    }

    #[test]
    fn min_cwnd_zero_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.min_cwnd = 0;
        let err = config_with(auto).validate().unwrap_err();
        assert!(err.contains("min-cwnd"), "got: {err}");
    }

    #[test]
    fn alpha_at_or_below_zero_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.alpha = 0.0;
        assert!(config_with(auto).validate().is_err());
        let mut auto = valid_auto_meta();
        auto.alpha = -0.5;
        assert!(config_with(auto).validate().is_err());
    }

    #[test]
    fn alpha_below_one_is_accepted() {
        // Passive-controller mode: alpha < 1.0 means "grow only when
        // recent is meaningfully faster than baseline" — the explicit
        // use case for relaxing the previous alpha > 1.0 constraint.
        let mut auto = valid_auto_meta();
        auto.alpha = 0.9;
        auto.beta = 1.1;
        assert!(config_with(auto).validate().is_ok());
    }

    #[test]
    fn beta_at_or_below_zero_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.alpha = 0.5;
        auto.beta = 0.0;
        let err = config_with(auto).validate().unwrap_err();
        assert!(err.contains("beta"), "got: {err}");
    }

    #[test]
    fn cross_percentile_config_validates() {
        // Cross-percentile mode: baseline at p40, current at p60, with
        // alpha/beta straddling the steady-state ratio. The validator
        // accepts both percentiles in (0, 1) with baseline <= current.
        let mut auto = valid_auto_meta();
        auto.baseline_percentile = 0.4;
        auto.current_percentile = 0.6;
        assert!(config_with(auto).validate().is_ok());
    }

    #[test]
    fn baseline_percentile_above_current_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.baseline_percentile = 0.6;
        auto.current_percentile = 0.4;
        let err = config_with(auto).validate().unwrap_err();
        assert!(
            err.contains("baseline-percentile") && err.contains("current-percentile"),
            "got: {err}",
        );
    }

    #[test]
    fn baseline_percentile_out_of_range_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.baseline_percentile = 1.0;
        let err = config_with(auto).validate().unwrap_err();
        assert!(err.contains("baseline-percentile"), "got: {err}");
    }

    #[test]
    fn non_finite_alpha_or_beta_is_rejected() {
        // NaN comparisons return false in either direction, so a plain
        // `auto.alpha <= 0.0` check would silently pass NaN through and
        // the controller would freeze in the hold band forever. The
        // `is_finite()` guard catches that.
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut auto = valid_auto_meta();
            auto.alpha = bad;
            assert!(
                config_with(auto).validate().is_err(),
                "alpha={bad} must be rejected",
            );
            let mut auto = valid_auto_meta();
            auto.beta = bad;
            assert!(
                config_with(auto).validate().is_err(),
                "beta={bad} must be rejected",
            );
        }
    }

    #[test]
    fn current_percentile_out_of_range_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.current_percentile = 1.0;
        let err = config_with(auto).validate().unwrap_err();
        assert!(err.contains("current-percentile"), "got: {err}");
    }

    #[test]
    fn ops_throttle_below_floor_is_rejected_under_auto_meta() {
        let mut config = config_with(valid_auto_meta());
        config.ops_throttle = 5;
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("ops-throttle") && err.contains("auto-meta-throttle"),
            "got: {err}",
        );
    }

    #[test]
    fn ops_throttle_at_or_above_floor_is_accepted_under_auto_meta() {
        let mut config = config_with(valid_auto_meta());
        config.ops_throttle = AUTO_META_MIN_OPS_THROTTLE;
        assert!(config.validate().is_ok());
        config.ops_throttle = AUTO_META_MIN_OPS_THROTTLE + 100;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn ops_throttle_below_floor_is_fine_without_auto_meta() {
        // The floor only applies when auto-meta forces a fixed 100ms
        // cadence. Without auto-meta, the adaptive get_replenish_interval
        // picks an interval that works for any rate.
        let config = ThrottleConfig {
            files_in_flight: ResolvedFilesInFlight::automatic(),
            apply_files_in_flight: true,
            admission_policy: AdmissionPolicy::Local,
            ops_throttle: 5,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: None,
            histogram_enabled: false,
            histogram_log_path: None,
            histogram_interval: std::time::Duration::from_secs(1),
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn alpha_greater_than_beta_is_rejected() {
        let mut auto = valid_auto_meta();
        auto.alpha = 1.6;
        auto.beta = 1.5;
        let err = config_with(auto).validate().unwrap_err();
        assert!(err.contains("alpha") && err.contains("beta"), "got: {err}");
    }

    #[test]
    fn histogram_log_without_throttle_is_rejected() {
        // Recording a log requires the throttle pipeline to be live.
        let config = ThrottleConfig {
            files_in_flight: ResolvedFilesInFlight::automatic(),
            apply_files_in_flight: true,
            admission_policy: AdmissionPolicy::Local,
            ops_throttle: 0,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: None,
            histogram_log_path: Some("/tmp/x.hdr".into()),
            histogram_enabled: false,
            histogram_interval: std::time::Duration::from_secs(1),
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("histogram") && err.contains("auto-meta-throttle"),
            "got: {err}"
        );
    }

    #[test]
    fn histogram_enabled_without_throttle_is_rejected() {
        // --auto-meta-histogram alone (no log path) without --auto-meta-throttle
        // is rejected for the same reason: nothing to histogram.
        let config = ThrottleConfig {
            files_in_flight: ResolvedFilesInFlight::automatic(),
            apply_files_in_flight: true,
            admission_policy: AdmissionPolicy::Local,
            ops_throttle: 0,
            iops_throttle: 0,
            chunk_size: 0,
            auto_meta: None,
            histogram_enabled: true,
            histogram_log_path: None,
            histogram_interval: std::time::Duration::from_secs(1),
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("histogram") && err.contains("auto-meta-throttle"),
            "got: {err}"
        );
    }

    #[test]
    fn histogram_interval_below_floor_is_rejected() {
        let mut config = config_with(valid_auto_meta());
        config.histogram_enabled = true;
        config.histogram_interval = std::time::Duration::from_millis(50);
        let err = config.validate().unwrap_err();
        assert!(err.contains("histogram-interval"), "got: {err}");
    }

    #[test]
    fn histogram_interval_above_ceiling_is_rejected() {
        let mut config = config_with(valid_auto_meta());
        config.histogram_enabled = true;
        config.histogram_interval = std::time::Duration::from_mins(2);
        let err = config.validate().unwrap_err();
        assert!(err.contains("histogram-interval"), "got: {err}");
    }

    #[test]
    fn histogram_defaults_pass_validation() {
        let mut config = config_with(valid_auto_meta());
        config.histogram_enabled = true;
        config.histogram_interval = std::time::Duration::from_secs(1);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn histogram_log_with_missing_parent_is_rejected() {
        let mut config = config_with(valid_auto_meta());
        config.histogram_log_path = Some("/nonexistent-dir-12345/foo.hdr".into());
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("histogram-log") && err.contains("parent"),
            "got: {err}",
        );
    }

    #[test]
    fn histogram_log_with_writable_parent_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config_with(valid_auto_meta());
        config.histogram_log_path = Some(dir.path().join("foo.hdr"));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn histogram_log_with_bare_filename_is_accepted() {
        // Path::parent() of "foo.hdr" returns Some("") — empty path, not
        // None. The validator must treat that as the current directory,
        // not as a missing parent.
        let mut config = config_with(valid_auto_meta());
        config.histogram_log_path = Some("bare-filename.hdr".into());
        assert!(
            config.validate().is_ok(),
            "validate err: {:?}",
            config.validate(),
        );
    }

    #[test]
    fn histogram_log_validation_uses_unique_probe_per_call() {
        // Two consecutive validations with the same path must succeed —
        // proving the probe file is removed cleanly and the filename
        // doesn't collide with itself.
        let dir = tempfile::tempdir().unwrap();
        let mut config = config_with(valid_auto_meta());
        config.histogram_log_path = Some(dir.path().join("log.hdr"));
        assert!(config.validate().is_ok());
        assert!(config.validate().is_ok());
    }
}
