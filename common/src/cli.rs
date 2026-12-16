//! Common CLI arguments shared by every RCP binary.
//!
//! Each binary flattens [`CommonArgs`] into its own clap struct via
//! `#[command(flatten)]`. Tool-specific arguments live in the binary itself.
//!
//! Fields intentionally NOT in this struct, so each binary can document them
//! accurately:
//! - `chunk_size` — rcp/rcpd parse as `bytesize::ByteSize` (e.g. "16MiB"),
//!   others as bare `u64`.
//! - `summary` — rcpd streams results to the master and never prints a summary.
//! - `quiet` — rcmp's `--quiet` also suppresses stdout differences (not just
//!   error output), so its help text differs from the other tools.

/// Shared help for the file-like operation concurrency setting.
pub const FILES_IN_FLIGHT_HELP: &str = "Maximum concurrent file-like operations. Local automatic defaults resolve from available CPU parallelism on this host, with a floor of 4. Use a positive integer for a finite ceiling or 'unlimited' to remove the user ceiling; lower internal safety ceilings may still apply. This applies to file copy, link, comparison, removal, chmod, and generation work.";

/// Common CLI flags flattened into every RCP binary.
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat clap Args struct flattened into every RCP binary CLI"
)]
#[derive(Debug, Clone, clap::Args)]
pub struct CommonArgs {
    // Progress & output
    /// Show progress
    #[arg(long, help_heading = "Progress & output")]
    pub progress: bool,
    /// Set the type of progress display
    ///
    /// If specified, --progress flag is implied.
    #[arg(long, value_name = "TYPE", help_heading = "Progress & output")]
    pub progress_type: Option<crate::ProgressType>,
    /// Set delay between progress updates
    ///
    /// Default is 200ms for interactive mode (`ProgressBar`) and 10s for non-interactive
    /// modes (`TextUpdates` and `json-lines`). If specified, --progress flag is implied. Accepts
    /// human-readable durations like "200ms", "10s", "5min".
    #[arg(
        long,
        value_name = "DELAY",
        help_heading = "Progress & output",
        default_value_if("progress_type", "json-lines", "10s")
    )]
    pub progress_delay: Option<String>,
    /// Verbose level (implies "summary"): -v INFO / -vv DEBUG / -vvv TRACE (default: ERROR)
    #[arg(short = 'v', long = "verbose", action = clap::ArgAction::Count, help_heading = "Progress & output")]
    pub verbose: u8,
    /// Write aggregate elapsed-scope timings to per-process JSON files
    ///
    /// The prefix is expanded with tool/role, hostname, PID and timestamp. Remote
    /// daemons write on their own hosts. Overlapping scope durations are cumulative,
    /// not percentages of command wall time. This also works with --quiet.
    #[arg(long, value_name = "PREFIX", help_heading = "Profiling")]
    pub timings: Option<String>,
    /// Include file, metadata, and tracker scopes in timing summaries and elapsed-scope traces
    #[arg(long, help_heading = "Profiling")]
    pub timings_detail: bool,
    /// Write dial9 runtime telemetry traces to a per-process directory
    ///
    /// The prefix is expanded with tool/role, hostname, PID and timestamp, creating a directory
    /// of rotating binary segments (`trace.0.bin` / `trace.0.bin.gz`). Remote daemons write on
    /// their own hosts. This also works with --quiet.
    #[arg(long, value_name = "PREFIX", help_heading = "Profiling")]
    pub dial9_trace: Option<String>,
    /// Comma-separated dial9 telemetry scopes to record when --dial9-trace is set
    ///
    /// Valid values: tokio, cpu, sched, process, tracing, all. Default: tokio,cpu.
    /// `sched` records Tokio worker context switches and requires `tokio`.
    #[arg(
        long,
        value_name = "SCOPES",
        value_delimiter = ',',
        default_values_t = [crate::Dial9Scope::Tokio, crate::Dial9Scope::Cpu],
        requires = "dial9_trace",
        help_heading = "Profiling"
    )]
    pub dial9_trace_scope: Vec<crate::Dial9Scope>,
    /// Total on-disk retention budget per process for dial9 trace segments (e.g. "100MiB", "16MiB")
    #[arg(
        long,
        value_name = "SIZE",
        default_value = "100MiB",
        requires = "dial9_trace",
        help_heading = "Profiling"
    )]
    pub dial9_max_size: bytesize::ByteSize,
    /// Maximum size per dial9 trace segment before rotating (default: min(20MiB, max-size / 4))
    #[arg(
        long,
        value_name = "SIZE",
        requires = "dial9_trace",
        help_heading = "Profiling"
    )]
    pub dial9_segment_size: Option<bytesize::ByteSize>,
    /// CPU sampling frequency in Hz for the dial9 `cpu` scope (1–10000)
    #[arg(
        long,
        value_name = "HZ",
        default_value_t = crate::dial9_telemetry::DEFAULT_DIAL9_CPU_FREQUENCY_HZ,
        requires = "dial9_trace",
        help_heading = "Profiling"
    )]
    pub dial9_cpu_frequency: u64,
    // Performance & throttling
    /// Throttle the number of operations per second (0 = no throttle)
    #[arg(
        long,
        default_value = "0",
        value_name = "N",
        help_heading = "Performance & throttling"
    )]
    pub ops_throttle: usize,
    /// Limit I/O operations per second (0 = no throttle)
    ///
    /// Requires --chunk-size to calculate I/O operations per file: ((`file_size` - 1) / `chunk_size`) + 1
    #[arg(
        long,
        default_value = "0",
        value_name = "N",
        help_heading = "Performance & throttling"
    )]
    pub iops_throttle: usize,
    /// Maximum concurrent file-like operations.
    #[arg(long, value_name = "N|unlimited", value_parser = parse_files_in_flight_limit,
          help = FILES_IN_FLIGHT_HELP,
          help_heading = "Performance & throttling",
          conflicts_with = "max_open_files")]
    pub max_files_in_flight: Option<crate::ConcurrencyLimit>,
    /// Legacy alias for `--max-files-in-flight` (`0` means automatic).
    #[arg(
        long,
        value_name = "N",
        hide = true,
        conflicts_with = "max_files_in_flight"
    )]
    pub max_open_files: Option<usize>,
    // Advanced settings
    /// Number of worker threads (0 = number of CPU cores)
    #[arg(
        long,
        default_value = "0",
        value_name = "N",
        help_heading = "Advanced settings"
    )]
    pub max_workers: usize,
    /// Number of blocking worker threads (0 = Tokio default of 512)
    #[arg(
        long,
        default_value = "0",
        value_name = "N",
        help_heading = "Advanced settings"
    )]
    pub max_blocking_threads: usize,
    // Congestion control (experimental, opt-in)
    /// Enable adaptive metadata-ops throttling (latency-ratio controller)
    #[arg(long, help_heading = "Congestion control")]
    pub auto_meta_throttle: bool,
    /// Initial concurrency window for adaptive metadata throttle
    #[arg(
        long,
        default_value = "1",
        value_name = "N",
        help_heading = "Congestion control"
    )]
    pub auto_meta_initial_cwnd: u32,
    /// Minimum concurrency window (floor below which cwnd cannot shrink)
    #[arg(
        long,
        default_value = "1",
        value_name = "N",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_min_cwnd: u32,
    /// Maximum concurrency window (ceiling on adaptive growth)
    #[arg(
        long,
        default_value = "4096",
        value_name = "N",
        help_heading = "Congestion control"
    )]
    pub auto_meta_max_cwnd: u32,
    /// Latency ratio below which cwnd grows (current / baseline).
    /// Default 1.3, sized to sit just below the steady-state p10/p50
    /// inter-quantile spread of typical metadata syscalls so the
    /// controller climbs only when the spread compresses. `alpha` may
    /// be set below 1.0 in passive matched mode (grow only when recent
    /// is meaningfully faster than baseline). The natural scale depends
    /// on the percentile pair: matched percentiles produce a steady-
    /// state ratio of 1.0; cross percentiles produce a ratio above 1.0
    /// set by the inter-quantile spread of the latency distribution.
    #[arg(
        long,
        default_value = "1.3",
        value_name = "F",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_alpha: f64,
    /// Latency ratio above which cwnd shrinks. Default 1.8, sized to
    /// sit above the steady-state p10/p50 spread so only genuine
    /// queueing-driven tail growth triggers a backoff.
    #[arg(
        long,
        default_value = "1.8",
        value_name = "F",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_beta: f64,
    /// Percentile (in `[0.0, 1.0)`) applied to the long-horizon window
    /// to derive the baseline statistic. Default 0.1 (p10): paired with
    /// the p50 current percentile this gives a cross-percentile ratio
    /// whose steady-state level tracks the lower-half spread of the
    /// per-syscall latency distribution and rises with queueing. With
    /// matched percentiles (`baseline == current`) the steady-state
    /// ratio sits near 1.0 instead.
    #[arg(
        long,
        default_value = "0.1",
        value_name = "F",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_baseline_percentile: f64,
    /// Percentile (in `[0.0, 1.0)`) applied to the short-horizon window
    /// to derive the current statistic. Default 0.5 (p50). Must be
    /// `>= baseline percentile`. See `--auto-meta-baseline-percentile`.
    #[arg(
        long,
        default_value = "0.5",
        value_name = "F",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_current_percentile: f64,
    /// How much to grow cwnd on each under-shoot tick
    #[arg(
        long,
        default_value = "1",
        value_name = "N",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_increase_step: u32,
    /// How much to shrink cwnd on each over-shoot tick
    #[arg(
        long,
        default_value = "1",
        value_name = "N",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_decrease_step: u32,
    /// Long-horizon sample window (e.g. "10s"). Drives the baseline
    /// percentile; samples older than this are evicted on every tick.
    #[arg(
        long,
        default_value = "10s",
        value_name = "DUR",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_long_window: humantime::Duration,
    /// Short-horizon sample window (e.g. "1s"). Drives the current-state
    /// percentile; must be strictly less than `--auto-meta-long-window`.
    #[arg(
        long,
        default_value = "1s",
        value_name = "DUR",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_short_window: humantime::Duration,
    /// Control-loop tick interval (e.g. "50ms")
    #[arg(
        long,
        default_value = "50ms",
        value_name = "DUR",
        help_heading = "Congestion control (advanced)"
    )]
    pub auto_meta_tick_interval: humantime::Duration,
    /// Enable in-memory HDR latency histograms per (side, op). Implies
    /// `--auto-meta-throttle`. Adds a distribution panel beneath the
    /// existing one-line-per-controller summary in the progress display.
    #[arg(long, help_heading = "Congestion control")]
    pub auto_meta_histogram: bool,
    /// Write a binary log of per-(side, op) HDR histograms to the given
    /// path. The file is truncated if it already exists — rename or move
    /// logs you want to keep across runs. Format documented in
    /// `docs/congestion_control.md`. Implies `--auto-meta-histogram` and
    /// `--auto-meta-throttle`.
    #[arg(long, value_name = "PATH", help_heading = "Congestion control")]
    pub auto_meta_histogram_log: Option<std::path::PathBuf>,
    /// Snapshot cadence for the histogram logger (e.g. "1s"). Drives both
    /// the panel refresh rate and the log-file record interval. Range
    /// `[100ms, 60s]`.
    #[arg(
        long,
        default_value = "1s",
        value_name = "DUR",
        help_heading = "Congestion control"
    )]
    pub auto_meta_histogram_interval: humantime::Duration,
}

impl CommonArgs {
    /// Build optional `dial9` telemetry settings when `--dial9-trace` is set.
    #[must_use]
    pub fn dial9_config(&self) -> Option<crate::Dial9Config> {
        let prefix = self.dial9_trace.as_ref()?;
        Some(crate::Dial9Config {
            prefix: prefix.clone(),
            scopes: crate::Dial9Scopes::from_items(&self.dial9_trace_scope),
            max_total_size: self.dial9_max_size.as_u64(),
            segment_size: self.dial9_segment_size.map(|size| size.as_u64()),
            cpu_frequency_hz: self.dial9_cpu_frequency,
        })
    }
    /// Build the shared tracing configuration for a local tool.
    #[must_use]
    pub fn tracing_config(&self, identifier: &str) -> crate::TracingConfig {
        crate::TracingConfig {
            timings_prefix: self.timings.clone(),
            timings_detail: self.timings_detail,
            dial9: self.dial9_config(),
            ..crate::TracingConfig::local(identifier)
        }
    }
    /// Resolves the effective file-like concurrency limit from `--max-files-in-flight` and
    /// the legacy `--max-open-files` flag.
    #[must_use]
    pub fn resolve_files_in_flight(&self) -> crate::ResolvedFilesInFlight {
        match (self.max_files_in_flight, self.max_open_files) {
            (Some(value), None) => crate::ResolvedFilesInFlight::explicit_limit(value),
            (None, Some(value)) => crate::ResolvedFilesInFlight::legacy(value),
            (None, None) => crate::ResolvedFilesInFlight::automatic(),
            (Some(_), Some(_)) => unreachable!("clap rejects conflicting file limits"),
        }
    }
    /// Build a [`crate::OutputConfig`]. `quiet`, `print_summary` and `format` are
    /// supplied by the caller (each binary owns its own `--quiet`, `--summary` and
    /// `--output-format` flags so it can document binary-specific semantics).
    #[must_use]
    pub fn output_config(
        &self,
        quiet: bool,
        print_summary: bool,
        format: crate::OutputFormat,
    ) -> crate::OutputConfig {
        crate::OutputConfig {
            quiet,
            verbose: self.verbose,
            print_summary,
            format,
            ..Default::default()
        }
    }
    /// Build a [`crate::RuntimeConfig`] from these args.
    #[must_use]
    pub fn runtime_config(&self) -> crate::RuntimeConfig {
        crate::RuntimeConfig {
            max_workers: self.max_workers,
            max_blocking_threads: self.max_blocking_threads,
        }
    }
    /// Build a [`crate::ThrottleConfig`]. `chunk_size` has different parser types per binary.
    #[must_use]
    pub fn throttle_config(
        &self,
        files_in_flight: crate::ResolvedFilesInFlight,
        chunk_size: u64,
    ) -> crate::ThrottleConfig {
        let auto_meta_implied = self.auto_meta_throttle
            || self.auto_meta_histogram
            || self.auto_meta_histogram_log.is_some();
        let auto_meta = auto_meta_implied.then(|| crate::AutoMetaThrottleConfig {
            initial_cwnd: self.auto_meta_initial_cwnd,
            min_cwnd: self.auto_meta_min_cwnd,
            max_cwnd: self.auto_meta_max_cwnd,
            alpha: self.auto_meta_alpha,
            beta: self.auto_meta_beta,
            increase_step: self.auto_meta_increase_step,
            decrease_step: self.auto_meta_decrease_step,
            baseline_percentile: self.auto_meta_baseline_percentile,
            current_percentile: self.auto_meta_current_percentile,
            long_window: self.auto_meta_long_window.into(),
            short_window: self.auto_meta_short_window.into(),
            tick_interval: self.auto_meta_tick_interval.into(),
        });
        crate::ThrottleConfig {
            files_in_flight,
            apply_files_in_flight: true,
            admission_policy: crate::AdmissionPolicy::Local,
            ops_throttle: self.ops_throttle,
            iops_throttle: self.iops_throttle,
            chunk_size,
            auto_meta,
            histogram_enabled: self.auto_meta_histogram || self.auto_meta_histogram_log.is_some(),
            histogram_log_path: self.auto_meta_histogram_log.clone(),
            histogram_interval: self.auto_meta_histogram_interval.into(),
        }
    }
    /// Returns true if any progress-related flag was set.
    ///
    /// `--auto-meta-histogram` implies progress because its sole purpose is
    /// to render a live distribution panel. `--auto-meta-histogram-log` does
    /// NOT imply progress — it writes to a file regardless of progress mode,
    /// and forcing a display would be worse UX for users who only want the
    /// file.
    #[must_use]
    pub fn progress_requested(&self) -> bool {
        self.progress
            || self.progress_type.is_some()
            || self.progress_delay.is_some()
            || self.auto_meta_histogram
    }

    /// Build user-facing [`crate::ProgressSettings`] when any progress flag was
    /// set, else `None`. `kind` selects the tool-specific printer. For `rcp`'s
    /// remote-master and `rcpd`'s remote progress modes, build `ProgressSettings`
    /// directly instead of using this helper.
    #[must_use]
    pub fn user_progress_settings(
        &self,
        kind: crate::progress::LocalProgressKind,
    ) -> Option<crate::ProgressSettings> {
        if !self.progress_requested() {
            return None;
        }
        Some(crate::ProgressSettings {
            progress_type: crate::GeneralProgressType::User {
                progress_type: self.progress_type.unwrap_or_default(),
                kind,
            },
            progress_delay: self.progress_delay.clone(),
        })
    }
}

/// Default attributes used to compare copied files with an existing destination.
pub const DEFAULT_OVERWRITE_COMPARE: &str = "size,mtime";

/// Suggest missing flags for retrying a failed copy or link with the original operands.
///
/// Pass the effective file settings only when the run can copy regular files and the
/// user left `--overwrite-compare` unspecified. Hard links already compare inode identity.
#[must_use]
pub fn overwrite_retry_hint(
    overwrite: bool,
    compare_files: Option<crate::preserve::FileSettings>,
    overwrite_filter: Option<crate::copy::OverwriteFilter>,
) -> String {
    let mut flags = Vec::new();
    if !overwrite {
        flags.push("--overwrite".to_owned());
    }
    if let Some(file) = compare_files {
        let attrs = file.user_and_time;
        let mut compare = if attrs.time { "size,mtime" } else { "content" }.to_owned();
        // the last chmod can fail after all the bytes and timestamps have landed.
        // comparing the full mode is meaningful only when it was preserved in full.
        if file.mode_mask & 0o7777 == 0o7777 {
            compare.push_str(",mode");
        }
        if attrs.uid {
            compare.push_str(",uid");
        }
        if attrs.gid {
            compare.push_str(",gid");
        }
        flags.push(format!("--overwrite-compare={compare}"));
    }
    let options = if flags.is_empty() {
        "the current overwrite settings.".to_owned()
    } else {
        flags.join(" ")
    };
    match overwrite_filter {
        Some(filter) => format!(
            "--overwrite-filter={filter} can skip partial files. Rerun the same command with {options}"
        ),
        None if flags.is_empty() => format!("Rerun the same command with {options}"),
        None => {
            format!("To update differing destination files, rerun the same command with {options}")
        }
    }
}

/// Parses a strictly positive `usize` CLI argument.
///
/// # Errors
///
/// Returns an error string if `value` cannot be parsed as a `usize` or is zero.
pub fn parse_positive_usize(value: &str) -> Result<std::num::NonZeroUsize, String> {
    let value = value.parse::<usize>().map_err(|error| error.to_string())?;
    std::num::NonZeroUsize::new(value).ok_or_else(|| "value must be at least 1".to_string())
}

/// Parses a `--max-files-in-flight` value (`unlimited` or a positive integer).
///
/// # Errors
///
/// Returns an error string if `value` is neither `"unlimited"` nor a positive `usize`.
pub fn parse_files_in_flight_limit(value: &str) -> Result<crate::ConcurrencyLimit, String> {
    if value == "unlimited" {
        return Ok(crate::ConcurrencyLimit::Unlimited);
    }
    parse_positive_usize(value).map(crate::ConcurrencyLimit::Limited)
}

/// Parses a strictly positive `u64` CLI argument.
///
/// # Errors
///
/// Returns an error string if `value` cannot be parsed as a `u64` or is zero.
pub fn parse_positive_u64(value: &str) -> Result<u64, String> {
    let value = value.parse::<u64>().map_err(|error| error.to_string())?;
    (value > 0)
        .then_some(value)
        .ok_or_else(|| "value must be at least 1".to_string())
}

#[cfg(test)]
mod implies_tests {
    use super::*;
    use clap::Parser;
    use std::num::NonZeroUsize;

    #[derive(Debug, Parser)]
    struct TestCli {
        #[command(flatten)]
        common: CommonArgs,
    }

    #[test]
    fn max_files_in_flight_resolves_cli_sources() {
        let explicit = TestCli::try_parse_from(["test", "--max-files-in-flight=1"])
            .expect("positive max-files-in-flight must parse")
            .common
            .resolve_files_in_flight();
        assert_eq!(
            explicit,
            crate::ResolvedFilesInFlight::explicit(NonZeroUsize::new(1).unwrap())
        );
        let explicit_unlimited =
            TestCli::try_parse_from(["test", "--max-files-in-flight=unlimited"])
                .expect("explicit unlimited max-files-in-flight must parse")
                .common
                .resolve_files_in_flight();
        assert_eq!(
            explicit_unlimited,
            crate::ResolvedFilesInFlight::unlimited()
        );
        let automatic = TestCli::try_parse_from(["test"])
            .expect("omitted max-files-in-flight must parse")
            .common
            .resolve_files_in_flight();
        assert_eq!(automatic.source(), crate::FilesInFlightSource::Automatic);
        let legacy_zero = TestCli::try_parse_from(["test", "--max-open-files=0"])
            .expect("legacy zero must parse")
            .common
            .resolve_files_in_flight();
        assert_eq!(legacy_zero.limit(), crate::ConcurrencyLimit::Unlimited);
        assert_eq!(
            legacy_zero.source(),
            crate::FilesInFlightSource::DeprecatedMaxOpenFiles
        );
        let legacy_positive = TestCli::try_parse_from(["test", "--max-open-files=7"])
            .expect("positive legacy value must parse")
            .common
            .resolve_files_in_flight();
        assert_eq!(legacy_positive, crate::ResolvedFilesInFlight::legacy(7));
    }

    #[test]
    fn max_files_in_flight_rejects_invalid_and_conflicting_values() {
        let zero = TestCli::try_parse_from(["test", "--max-files-in-flight=0"])
            .expect_err("zero max-files-in-flight must be rejected");
        assert!(zero.to_string().contains("value must be at least 1"));
        assert!(TestCli::try_parse_from(["test", "--max-files-in-flight=nope"]).is_err());
        assert!(
            TestCli::try_parse_from(["test", "--max-files-in-flight=1", "--max-open-files=1",])
                .is_err()
        );
    }

    #[test]
    fn max_files_in_flight_help_stays_local_to_shared_tools() {
        let help = TestCli::try_parse_from(["test", "--help"])
            .expect_err("help must stop clap parsing")
            .to_string();
        assert!(help.contains(
            "Local automatic defaults resolve from available CPU parallelism on this host"
        ));
        assert!(
            !help.contains("source rcpd"),
            "shared CLI help must not describe remote negotiation: {help}"
        );
    }

    #[test]
    fn long_help_only_advertises_max_files_in_flight() {
        let help = TestCli::try_parse_from(["test", "--help"])
            .expect_err("help must stop clap parsing")
            .to_string();
        assert!(help.contains("--max-files-in-flight"));
        assert!(!help.contains("--max-open-files"));
    }

    #[test]
    fn auto_meta_histogram_implies_throttle_at_cli() {
        let cli = TestCli::parse_from(["test", "--auto-meta-histogram"]);
        let throttle = cli
            .common
            .throttle_config(cli.common.resolve_files_in_flight(), 0);
        assert!(
            throttle.auto_meta.is_some(),
            "histogram flag must imply auto_meta"
        );
        assert!(throttle.histogram_enabled);
    }

    #[test]
    fn auto_meta_histogram_log_implies_throttle_at_cli() {
        let cli = TestCli::parse_from(["test", "--auto-meta-histogram-log", "/tmp/x.hdr"]);
        let throttle = cli
            .common
            .throttle_config(cli.common.resolve_files_in_flight(), 0);
        assert!(
            throttle.auto_meta.is_some(),
            "histogram-log flag must imply auto_meta"
        );
        assert!(throttle.histogram_log_path.is_some());
    }

    #[test]
    fn no_auto_meta_flags_means_no_throttle() {
        let cli = TestCli::parse_from(["test"]);
        let throttle = cli
            .common
            .throttle_config(cli.common.resolve_files_in_flight(), 0);
        assert!(throttle.auto_meta.is_none());
        assert!(!throttle.histogram_enabled);
    }

    /// `--auto-meta-histogram` (panel-only) sets `auto_meta_throttle = false`.
    ///
    /// The rcp binary uses this distinction when building `RcpdConfig`: it
    /// gates `RcpdConfig::auto_meta` on `auto_meta_throttle || histogram_log
    /// .is_some()`, so that the panel-only flag does NOT silently enable the
    /// throttle pipeline on remote daemons.  This test pins that distinction
    /// at the `CommonArgs` level so a future refactor cannot accidentally
    /// collapse the two flags.
    #[test]
    fn panel_flag_does_not_set_explicit_throttle_field() {
        let cli = TestCli::parse_from(["test", "--auto-meta-histogram"]);
        // `throttle_config()` returns `auto_meta = Some(...)` because the
        // panel needs the throttle pipeline locally — that's intentional.
        assert!(
            cli.common
                .throttle_config(cli.common.resolve_files_in_flight(), 0)
                .auto_meta
                .is_some()
        );
        // But the *explicit* throttle field must stay false so the rcp binary
        // can distinguish "panel only" from "user explicitly asked for throttle".
        assert!(
            !cli.common.auto_meta_throttle,
            "--auto-meta-histogram must not set auto_meta_throttle"
        );
        // And no log path either.
        assert!(cli.common.auto_meta_histogram_log.is_none());
    }

    #[test]
    fn auto_meta_histogram_implies_progress() {
        let cli = TestCli::parse_from(["test", "--auto-meta-histogram"]);
        assert!(
            cli.common.progress_requested(),
            "--auto-meta-histogram alone must imply progress so the panel actually renders",
        );
    }

    #[test]
    fn auto_meta_histogram_log_does_not_imply_progress() {
        // the log file writes regardless of progress; user can opt in to
        // progress separately. don't force it on them.
        let cli = TestCli::parse_from(["test", "--auto-meta-histogram-log", "/tmp/x.hdr"]);
        assert!(
            !cli.common.progress_requested(),
            "--auto-meta-histogram-log alone should NOT imply progress",
        );
    }

    #[test]
    fn dial9_defaults_disabled_until_trace_prefix_is_set() {
        let cli = TestCli::parse_from(["test"]);
        assert!(cli.common.dial9_config().is_none());
        assert!(cli.common.tracing_config("tool").dial9.is_none());
    }

    #[test]
    fn dial9_cli_flags_populate_config_and_defaults() {
        let default_cli = TestCli::parse_from(["test", "--dial9-trace=/tmp/d9"]);
        let default_cfg = default_cli.common.dial9_config().unwrap();
        assert_eq!(default_cfg.prefix, "/tmp/d9");
        assert_eq!(default_cfg.scopes, crate::Dial9Scopes::default());
        assert_eq!(
            default_cfg.max_total_size,
            crate::dial9_telemetry::DEFAULT_DIAL9_MAX_SIZE
        );
        assert_eq!(default_cfg.segment_size, None);
        assert_eq!(
            default_cfg.cpu_frequency_hz,
            crate::dial9_telemetry::DEFAULT_DIAL9_CPU_FREQUENCY_HZ
        );
        assert!(default_cfg.validate().is_ok());
        let custom_cli = TestCli::parse_from([
            "test",
            "--dial9-trace=/var/tmp/my trace",
            "--dial9-trace-scope=tokio,cpu,process,tracing",
            "--dial9-max-size=16MiB",
            "--dial9-segment-size=4MiB",
            "--dial9-cpu-frequency=250",
        ]);
        let custom_cfg = custom_cli.common.dial9_config().unwrap();
        assert_eq!(custom_cfg.prefix, "/var/tmp/my trace");
        assert_eq!(
            custom_cfg.scopes,
            crate::Dial9Scopes {
                tokio: true,
                cpu: true,
                sched: false,
                process: true,
                tracing: true,
            }
        );
        assert_eq!(custom_cfg.max_total_size, 16 * 1024 * 1024);
        assert_eq!(custom_cfg.segment_size, Some(4 * 1024 * 1024));
        assert_eq!(custom_cfg.cpu_frequency_hz, 250);
        assert!(custom_cfg.validate().is_ok());
    }

    #[test]
    fn dial9_tuning_flags_require_dial9_trace() {
        for flag in [
            "--dial9-trace-scope=all",
            "--dial9-max-size=16MiB",
            "--dial9-segment-size=4MiB",
            "--dial9-cpu-frequency=50",
        ] {
            let err = TestCli::try_parse_from(["test", flag])
                .expect_err(&format!("{flag} without --dial9-trace must fail"));
            assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
            assert!(err.to_string().contains("--dial9-trace"), "{err}");
        }
    }
}
