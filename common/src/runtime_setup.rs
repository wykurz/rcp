//! Runtime, tracing, and throttle bring-up used by [`crate::run`].
//!
//! This module gathers the process-startup plumbing that configures the
//! tokio runtime, installs the tracing subscriber, primes the throttle
//! replenishers, and wires the adaptive metadata-ops control loops. It is
//! kept separate from the crate root purely to keep `lib.rs` focused on the
//! public surface.

use crate::config::{
    AdmissionPolicy, AutoMetaThrottleConfig, ConcurrencyLimit, RuntimeConfig, ThrottleConfig,
    TracingConfig,
};
use crate::{
    PBAR, PROGRESS, REMOTE_RUNTIME_STATS, RuntimeStats, auto_meta, histogram_logger, is_localhost,
    observability, progress, store_logger_cancel, store_logger_handle, walk,
};
use anyhow::Context;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::prelude::*;

struct LocalTimeFormatter;

impl tracing_subscriber::fmt::time::FormatTime for LocalTimeFormatter {
    fn format_time(
        &self,
        writer: &mut tracing_subscriber::fmt::format::Writer<'_>,
    ) -> std::fmt::Result {
        let now = chrono::Local::now();
        writer.write_str(&now.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
    }
}

struct ProgWriter;

impl ProgWriter {
    fn new() -> Self {
        Self
    }
}

impl std::io::Write for ProgWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        PBAR.suspend(|| std::io::stdout().write(buf))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        std::io::stdout().flush()
    }
}

fn read_env_or_default<T: std::str::FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(val) => match val.parse() {
            Ok(val) => val,
            Err(_) => default,
        },
        Err(_) => default,
    }
}

/// Collects the runtime statistics of the current process: CPU time, peak memory, context
/// switches and page faults, each for every thread, including threads that have ended.
#[must_use]
pub fn collect_runtime_stats() -> RuntimeStats {
    // getrusage(2) on the calling process fails only for arguments this code never passes; a
    // zeroed result keeps the summary printing if it ever does
    let Ok(usage) = resource_usage() else {
        return RuntimeStats::default();
    };
    let count = |value: libc::c_long| u64::try_from(value).unwrap_or(0);
    let vmhwm_kb = procfs::process::Process::myself()
        .and_then(|process| process.status())
        .ok()
        .and_then(|status| status.vmhwm);
    RuntimeStats {
        cpu_time_user_ms: milliseconds(usage.ru_utime),
        cpu_time_kernel_ms: milliseconds(usage.ru_stime),
        peak_rss_bytes: peak_rss_bytes(vmhwm_kb, &usage),
        voluntary_context_switches: count(usage.ru_nvcsw),
        involuntary_context_switches: count(usage.ru_nivcsw),
        minor_page_faults: count(usage.ru_minflt),
        major_page_faults: count(usage.ru_majflt),
    }
}

/// Whole milliseconds of a CPU time from getrusage(2), which counts in microseconds.
fn milliseconds(time: libc::timeval) -> u64 {
    let seconds = u64::try_from(time.tv_sec).unwrap_or(0);
    let microseconds = u64::try_from(time.tv_usec).unwrap_or(0);
    seconds
        .saturating_mul(1000)
        .saturating_add(microseconds / 1000)
}

/// Peak resident set size in bytes, from a value in kB.
///
/// `VmHWM` in /proc is the peak of this program's own memory. `ru_maxrss` also covers the image
/// the process had before `exec` (its parent's, after `vfork`), so it only stands in when /proc
/// cannot be read.
fn peak_rss_bytes(vmhwm_kb: Option<u64>, usage: &libc::rusage) -> u64 {
    vmhwm_kb
        .unwrap_or_else(|| u64::try_from(usage.ru_maxrss).unwrap_or(0))
        .saturating_mul(1024)
}

/// What the calling process used, from getrusage(2).
///
/// It covers every thread, unlike the context switch counts in `/proc/[pid]/status`, which are
/// those of one thread, and it counts CPU time in microseconds where /proc counts clock ticks.
fn resource_usage() -> std::io::Result<libc::rusage> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // safety: "usage" points at writable memory of the right size and the result is checked
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // safety: the kernel filled the structure in, and it was zeroed to begin with
    Ok(unsafe { usage.assume_init() })
}

/// The lines that report one process, each starting with `prefix` (the role, or nothing).
fn runtime_stats_text(prefix: &str, stats: &RuntimeStats) -> String {
    let cpu_total =
        std::time::Duration::from_millis(stats.cpu_time_user_ms + stats.cpu_time_kernel_ms);
    let cpu_kernel = std::time::Duration::from_millis(stats.cpu_time_kernel_ms);
    let cpu_user = std::time::Duration::from_millis(stats.cpu_time_user_ms);
    format!(
        "{prefix}cpu time : {cpu_total:.2?} | k: {cpu_kernel:.2?} | u: {cpu_user:.2?}\n\
         {prefix}peak RSS : {:.2?}\n\
         {prefix}context switches : {} voluntary | {} involuntary\n\
         {prefix}page faults : {} minor | {} major",
        bytesize::ByteSize(stats.peak_rss_bytes),
        stats.voluntary_context_switches,
        stats.involuntary_context_switches,
        stats.minor_page_faults,
        stats.major_page_faults,
    )
}

/// The summary as one JSON object: its own fields, the wall time, the statistics of the process
/// that prints it and, after a remote copy, those of each daemon under `remote`.
///
/// Every value is an exact number; nothing is scaled or rounded for reading.
fn summary_json(
    summary: &impl serde::Serialize,
    walltime: std::time::Duration,
    stats: &RuntimeStats,
    remote: Option<&crate::RemoteRuntimeStats>,
) -> serde_json::Value {
    let fields = |value: serde_json::Value| match value {
        serde_json::Value::Object(fields) => fields,
        // every summary is a struct, so this arm only keeps a foreign shape visible
        other => serde_json::Map::from_iter([("summary".to_string(), other)]),
    };
    let process = |stats: &RuntimeStats| {
        fields(serde_json::to_value(stats).unwrap_or(serde_json::Value::Null))
    };
    let mut object = fields(serde_json::to_value(summary).unwrap_or(serde_json::Value::Null));
    object.insert(
        "walltime_ms".to_string(),
        u64::try_from(walltime.as_millis())
            .unwrap_or(u64::MAX)
            .into(),
    );
    object.extend(process(stats));
    if let Some(remote) = remote {
        let role = |host: &str, stats: &RuntimeStats| {
            let mut role = process(stats);
            role.insert("host".to_string(), host.into());
            serde_json::Value::Object(role)
        };
        object.insert(
            "remote".to_string(),
            serde_json::json!({
                "source": role(&remote.source_host, &remote.source_stats),
                "destination": role(&remote.dest_host, &remote.dest_stats),
            }),
        );
    }
    serde_json::Value::Object(object)
}

/// The JSON summary of the operation this process just finished.
pub(crate) fn json_summary(summary: &impl serde::Serialize) -> serde_json::Value {
    let remote = REMOTE_RUNTIME_STATS.lock().unwrap().take();
    summary_json(
        summary,
        PROGRESS.get_duration(),
        &collect_runtime_stats(),
        remote.as_ref(),
    )
}

fn print_runtime_stats_for_role(prefix: &str, stats: &RuntimeStats) {
    println!("{}", runtime_stats_text(prefix, stats));
}

#[rustfmt::skip]
pub(crate) fn print_runtime_stats() {
    // check if we have remote runtime stats (from a remote copy operation)
    let remote_stats = REMOTE_RUNTIME_STATS.lock().unwrap().take();
    if let Some(remote) = remote_stats {
        // print global walltime first
        println!("walltime : {:.2?}", &PROGRESS.get_duration());
        println!();
        let source_is_local = is_localhost(&remote.source_host);
        let dest_is_local = is_localhost(&remote.dest_host);
        // collect master stats
        let master_stats = collect_runtime_stats();
        // print non-localhost roles first
        if !source_is_local {
            println!("SOURCE ({}):", remote.source_host);
            print_runtime_stats_for_role("  ", &remote.source_stats);
            println!();
        }
        if !dest_is_local {
            println!("DESTINATION ({}):", remote.dest_host);
            print_runtime_stats_for_role("  ", &remote.dest_stats);
            println!();
        }
        // print combined localhost section
        match (source_is_local, dest_is_local) {
            (true, true) => {
                println!("MASTER + SOURCE + DESTINATION (localhost):");
                print_runtime_stats_for_role("  master ", &master_stats);
                print_runtime_stats_for_role("  source ", &remote.source_stats);
                print_runtime_stats_for_role("  dest   ", &remote.dest_stats);
            }
            (true, false) => {
                println!("MASTER + SOURCE (localhost):");
                print_runtime_stats_for_role("  master ", &master_stats);
                print_runtime_stats_for_role("  source ", &remote.source_stats);
            }
            (false, true) => {
                println!("MASTER + DESTINATION (localhost):");
                print_runtime_stats_for_role("  master ", &master_stats);
                print_runtime_stats_for_role("  dest   ", &remote.dest_stats);
            }
            (false, false) => {
                println!("MASTER (localhost):");
                print_runtime_stats_for_role("  ", &master_stats);
            }
        }
        return;
    }
    // local operation - print stats for this process only
    println!("walltime : {:.2?}", &PROGRESS.get_duration());
    print_runtime_stats_for_role("", &collect_runtime_stats());
}

/// Raise the soft descriptor limit to the inherited hard ceiling when permitted.
fn raise_open_file_limit() -> Result<u64, std::io::Error> {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // safety: we pass a valid "rlim" pointer and the result is checked
    let result = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut rlim) };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(raise_soft_limit(rlim, |limit| {
        // safety: `limit` is valid for reads; only the process soft limit changes
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, limit) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }))
}

/// Return the effective soft limit, retaining the observed limit if raising it fails.
fn raise_soft_limit(
    mut limit: libc::rlimit,
    set_limit: impl FnOnce(&libc::rlimit) -> Result<(), std::io::Error>,
) -> u64 {
    let inherited_soft = limit.rlim_cur;
    if inherited_soft < limit.rlim_max {
        limit.rlim_cur = limit.rlim_max;
        match set_limit(&limit) {
            Ok(()) => tracing::info!(
                "Raised soft descriptor limit from {inherited_soft} to {}",
                limit.rlim_cur,
            ),
            Err(error) => {
                tracing::warn!(target: NOTICE_TARGET,
                    "Could not raise soft RLIMIT_NOFILE from {inherited_soft} to inherited hard limit {}; using {inherited_soft}: {error:#}",
                    limit.rlim_max,
                );
                return inherited_soft;
            }
        }
    }
    limit.rlim_cur
}

/// Generate a debug log filename formatted as `{prefix}-{utc-timestamp}-{pid}`.
#[must_use]
pub fn generate_debug_log_filename(prefix: &str) -> String {
    let now = chrono::Utc::now();
    let timestamp = now.format("%Y-%m-%dT%H:%M:%S").to_string();
    let process_id = std::process::id();
    format!("{prefix}-{timestamp}-{process_id}")
}

/// Generate the shared `{prefix}-{identifier}-{hostname}-{pid}-{timestamp}` base
/// used for per-process trace files and `dial9` trace directories.
#[must_use]
pub(crate) fn generate_trace_base(prefix: &str, identifier: &str) -> String {
    let hostname = crate::host::current().name_or_unknown();
    let pid = std::process::id();
    let timestamp = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%SZ");
    format!("{prefix}-{identifier}-{hostname}-{pid}-{timestamp}")
}

/// Generate a trace filename with identifier, hostname, PID, and timestamp.
///
/// `identifier` should be "rcp", "rcpd-source", or "rcpd-destination"
#[must_use]
pub fn generate_trace_filename(prefix: &str, identifier: &str, extension: &str) -> String {
    let base = generate_trace_base(prefix, identifier);
    format!("{base}.{extension}")
}

/// The tracing target for rcp's own user-facing NOTICES: advice about the invocation that a user
/// must see without having to ask for it with `-v`.
///
/// The verbose-level filter (`build_verbose_env_filter`, below) gives this target its own `warn`
/// directive, which is more specific than the global level, so a notice renders at the DEFAULT
/// verbosity while everything else stays at `error`. That targeting is the whole point. Raising the
/// global default to `warn` instead would also expose per-entry warnings, so one failed subtree
/// could print thousands of lines.
///
/// **The bar for putting an event here** is that it is advice about the INVOCATION or the host it
/// runs on — constant in volume however large the tree, and actionable by changing the command
/// line or a host setting. A per-entry event does not qualify, however important it looks. Current
/// notices cover source-root ACL heuristics, deprecated options, explicit concurrency clamps,
/// profiling artifacts, startup safety fallbacks, and a destination host whose TCP receive buffers
/// cannot grow.
///
/// Three things hold, deliberately:
///
/// - `--quiet` suppresses it, along with ordinary logs. Only an explicitly requested timing
///   summary or `dial9` `tracing` span scope installs a subscriber in quiet mode, and neither
///   installs a notice/log layer.
/// - `RUST_LOG` does NOT suppress it. The directive is added after `EnvFilter::from_default_env`
///   and replaces any directive for the same target, exactly as the `tokio` / `quinn` / `rustls` /
///   `h2` directives and the verbosity level itself already do. `RUST_LOG` still raises verbosity
///   for targets this filter does not name.
/// - It is a `warn!` and not an `error!`: the operation can still succeed and its exit code is
///   unchanged. A notice is advice; some notices also describe heuristics rather than failures.
pub const NOTICE_TARGET: &str = "rcp::notice";

/// Build the verbose-level [`tracing_subscriber::EnvFilter`] used by every
/// non-profile tracing layer (file, fmt, remote). Excludes noisy deps that are
/// rarely useful when debugging rcp.
fn build_verbose_env_filter(verbose: u8) -> tracing_subscriber::EnvFilter {
    let level_directive = match verbose {
        0 => "error".parse().unwrap(),
        1 => "info".parse().unwrap(),
        2 => "debug".parse().unwrap(),
        _ => "trace".parse().unwrap(),
    };
    tracing_subscriber::EnvFilter::from_default_env()
        .add_directive(level_directive)
        // rcp's own notices, visible at every verbosity including the default. Built from the
        // constant rather than spelled out, so the target and the directive cannot drift apart.
        // This layer builder is shared by the master's console/file layers AND by an rcpd's
        // forwarding layer, so one directive covers both ends of a remote copy: without it here,
        // an rcpd at the default verbosity would never even SEND the notice.
        .add_directive(format!("{NOTICE_TARGET}=warn").parse().unwrap())
        // remote dry-run preview lines must pass rcpd's forwarding filter even at verbose == 0
        .add_directive(format!("{}=info", crate::DRY_RUN_TARGET).parse().unwrap())
        .add_directive("tokio=info".parse().unwrap())
        .add_directive("runtime=info".parse().unwrap())
        .add_directive("quinn=warn".parse().unwrap())
        .add_directive("rustls=warn".parse().unwrap())
        .add_directive("h2=warn".parse().unwrap())
        .add_directive("rcp::timing=off".parse().unwrap())
}

/// Build the [`tracing_subscriber::EnvFilter`] used by chrome/flame profile
/// layers. Profiling layers don't share the verbose-level filter because they
/// have their own `--profile-level`. Returns the formatted filter string —
/// callers re-parse it per layer because `EnvFilter` isn't `Clone`.
fn build_profile_filter_str(profile_level: Option<&str>) -> anyhow::Result<String> {
    let level_str = profile_level.unwrap_or("trace");
    let valid_levels = ["trace", "debug", "info", "warn", "error", "off"];
    if !valid_levels.contains(&level_str.to_lowercase().as_str()) {
        anyhow::bail!(
            "Invalid --profile-level '{level_str}'. Valid values: trace, debug, info, warn, error, off"
        );
    }
    // list explicit dial9 internal targets rather than bare `dial9=off`, which in EnvFilter
    // prefix-matches any target starting with "dial9" (such as test binaries like `dial9_e2e`)
    Ok(format!(
        "tokio=off,quinn=off,h2=off,hyper=off,rustls=off,rcp::timing=off,dial9_core=off,dial9_tokio_telemetry=off,dial9_perf_self_profile=off,dial9_worker=off,dial9_telemetry=off,dial9_utils=off,dial9_offline_symbolizer=off,{level_str}"
    ))
}

/// Guards from chrome/flame tracing layers that must outlive the runtime to
/// flush traces on shutdown. Hold the returned struct for the lifetime of the
/// run.
#[expect(
    dead_code,
    reason = "fields are kept alive only for their Drop side-effects"
)]
pub(crate) struct TracingGuards {
    chrome: Option<tracing_chrome::FlushGuard>,
    flame: Option<tracing_flame::FlushGuard<std::io::BufWriter<std::fs::File>>>,
    timing: Option<crate::timing::TimingGuard>,
}

impl TracingGuards {
    pub(crate) fn finish(&self) -> anyhow::Result<()> {
        if let Some(timing) = &self.timing {
            timing.finish()?;
        }
        Ok(())
    }
}

fn open_timing_output(
    prefix: &str,
    identifier: &str,
    extension: &str,
) -> anyhow::Result<(std::fs::File, String)> {
    let filename = generate_trace_filename(prefix, identifier, extension);
    let file = std::fs::File::create(&filename)
        .with_context(|| format!("failed to create timing output at '{filename}'"))?;
    Ok((file, filename))
}

fn install_quiet_tracing_subscriber(
    verbose: u8,
    tracing_config: TracingConfig,
    dial9_tracing_enabled: bool,
) -> anyhow::Result<TracingGuards> {
    assert!(
        verbose == 0,
        "Quiet mode and verbose mode are mutually exclusive"
    );
    let dial9_layer = if dial9_tracing_enabled {
        let filter_str = build_profile_filter_str(tracing_config.profile_level.as_deref())?;
        Some(
            dial9_utils::tracing_layer::Dial9TracingLayer::new()
                .with_filter(tracing_subscriber::EnvFilter::new(filter_str)),
        )
    } else {
        None
    };
    let mut timing_guard = None;
    let timing_layer = if let Some(prefix) = &tracing_config.timings_prefix {
        let (file, _) =
            open_timing_output(prefix, &tracing_config.trace_identifier, "timings.json")?;
        let (layer, guard) =
            crate::timing::TimingLayer::new(tracing_config.trace_identifier, Some(file), None);
        timing_guard = Some(guard);
        Some(layer.with_filter(crate::timing::timing_filter(tracing_config.timings_detail)))
    } else {
        None
    };
    if timing_layer.is_some() || dial9_layer.is_some() {
        tracing_subscriber::registry()
            .with(timing_layer)
            .with(dial9_layer)
            .init();
    }
    Ok(TracingGuards {
        chrome: None,
        flame: None,
        timing: timing_guard,
    })
}

fn build_debug_log_layer<S>(
    debug_log_file: Option<String>,
    verbose: u8,
) -> anyhow::Result<Option<impl tracing_subscriber::Layer<S>>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    debug_log_file
        .map(|log_file_path| {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_file_path)
                .with_context(|| format!("failed to create debug log file at '{log_file_path}'"))?;
            anyhow::Ok(
                tracing_subscriber::fmt::layer()
                    .with_target(true)
                    .with_line_number(true)
                    .with_thread_ids(true)
                    .with_timer(LocalTimeFormatter)
                    .with_ansi(false)
                    .with_writer(file)
                    .with_filter(build_verbose_env_filter(verbose)),
            )
        })
        .transpose()
}

fn build_console_fmt_layer<S>(
    has_remote_layer: bool,
    verbose: u8,
) -> Option<impl tracing_subscriber::Layer<S>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    (!has_remote_layer).then(|| {
        tracing_subscriber::fmt::layer()
            .with_target(true)
            .with_line_number(true)
            .with_span_events(if verbose > 2 {
                FmtSpan::NEW | FmtSpan::CLOSE
            } else {
                FmtSpan::NONE
            })
            .with_timer(LocalTimeFormatter)
            .pretty()
            .with_writer(ProgWriter::new)
            .with_filter(build_verbose_env_filter(verbose))
    })
}

fn build_timing_layer<S>(
    timings_prefix: Option<&str>,
    chrome_trace_prefix: Option<&str>,
    timings_detail: bool,
    trace_identifier: &str,
    startup_notices: &mut Vec<String>,
) -> anyhow::Result<(
    Option<impl tracing_subscriber::Layer<S>>,
    Option<crate::timing::TimingGuard>,
)>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    if timings_prefix.is_none() && chrome_trace_prefix.is_none() {
        return Ok((None, None));
    }
    let summary = timings_prefix
        .map(|prefix| {
            let (file, filename) = open_timing_output(prefix, trace_identifier, "timings.json")?;
            startup_notices.push(format!("Timing summary will be written to: {filename}"));
            anyhow::Ok(file)
        })
        .transpose()?;
    let timeline = chrome_trace_prefix
        .map(|prefix| {
            let (file, filename) = open_timing_output(prefix, trace_identifier, "scopes.json")
                .context("failed to create Chrome trace file for elapsed scopes")?;
            startup_notices.push(format!(
                "Elapsed scope timeline will be written to: {filename}"
            ));
            anyhow::Ok(file)
        })
        .transpose()?;
    let (layer, guard) =
        crate::timing::TimingLayer::new(trace_identifier.to_string(), summary, timeline);
    Ok((
        Some(layer.with_filter(crate::timing::timing_filter(timings_detail))),
        Some(guard),
    ))
}

fn build_tokio_console_layer<S>(
    tokio_console: bool,
    tokio_console_port: Option<u16>,
    startup_notices: &mut Vec<String>,
) -> Option<impl tracing_subscriber::Layer<S>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    tokio_console.then(|| {
        let console_port = tokio_console_port.unwrap_or(6669);
        let retention_seconds: u64 =
            read_env_or_default("RCP_TOKIO_TRACING_CONSOLE_RETENTION_SECONDS", 60);
        startup_notices.push(format!(
            "Tokio console server listening on 127.0.0.1:{console_port}"
        ));
        console_subscriber::ConsoleLayer::builder()
            .retention(std::time::Duration::from_secs(retention_seconds))
            .server_addr(([127, 0, 0, 1], console_port))
            .spawn()
    })
}

/// Install the global [`tracing_subscriber`] registry from a [`TracingConfig`].
/// Caller must hold the returned [`TracingGuards`] until the run finishes so
/// that chrome/flame traces are flushed before the file handles close.
///
/// Quiet mode installs only explicitly requested timing summaries and `dial9`
/// tracing span bridging; ordinary logs stay disabled.
pub(crate) fn install_tracing_subscriber(
    quiet: bool,
    verbose: u8,
    tracing_config: TracingConfig,
) -> anyhow::Result<TracingGuards> {
    let dial9_tracing_enabled = tracing_config
        .dial9
        .as_ref()
        .is_some_and(|dial9| dial9.scopes.tracing);
    if quiet {
        return install_quiet_tracing_subscriber(verbose, tracing_config, dial9_tracing_enabled);
    }
    let TracingConfig {
        remote_layer: remote_tracing_layer,
        debug_log_file,
        chrome_trace_prefix,
        timings_prefix,
        timings_detail,
        flamegraph_prefix,
        trace_identifier,
        profile_level,
        tokio_console,
        tokio_console_port,
        ..
    } = tracing_config;
    let file_layer = build_debug_log_layer(debug_log_file, verbose)?;
    // fmt_layer for local console output (when not using remote tracing)
    let fmt_layer = build_console_fmt_layer(remote_tracing_layer.is_some(), verbose);
    // apply env_filter to remote_tracing_layer so it respects verbose level
    let remote_tracing_layer =
        remote_tracing_layer.map(|layer| layer.with_filter(build_verbose_env_filter(verbose)));
    let mut startup_notices = Vec::new();
    let mut startup_errors = Vec::new();
    let (timing_layer, timing_guard) = build_timing_layer(
        timings_prefix.as_deref(),
        chrome_trace_prefix.as_deref(),
        timings_detail,
        &trace_identifier,
        &mut startup_notices,
    )?;
    let console_layer =
        build_tokio_console_layer(tokio_console, tokio_console_port, &mut startup_notices);
    // chrome/flame/dial9 tracing layers share a profile filter; build the string
    // once and re-parse per layer (EnvFilter isn't Clone).
    let profile_filter_str =
        (chrome_trace_prefix.is_some() || flamegraph_prefix.is_some() || dial9_tracing_enabled)
            .then(|| build_profile_filter_str(profile_level.as_deref()))
            .transpose()?;
    let make_profile_filter =
        || tracing_subscriber::EnvFilter::new(profile_filter_str.as_ref().unwrap());
    let dial9_layer = dial9_tracing_enabled.then(|| {
        dial9_utils::tracing_layer::Dial9TracingLayer::new().with_filter(make_profile_filter())
    });
    let mut chrome_guard = None;
    let chrome_layer = chrome_trace_prefix
        .as_ref()
        .map(|prefix| {
            let filename = generate_trace_filename(prefix, &trace_identifier, "json");
            let file = std::fs::File::create(&filename)
                .with_context(|| format!("failed to create Chrome trace file at '{filename}'"))?;
            startup_notices.push(format!("Chrome trace will be written to: {filename}"));
            let (layer, guard) = tracing_chrome::ChromeLayerBuilder::new()
                .writer(file)
                .include_args(true)
                .build();
            chrome_guard = Some(guard);
            anyhow::Ok(layer.with_filter(make_profile_filter()))
        })
        .transpose()?;
    let mut flame_guard = None;
    let flame_layer = flamegraph_prefix.as_ref().and_then(|prefix| {
        let filename = generate_trace_filename(prefix, &trace_identifier, "folded");
        match tracing_flame::FlameLayer::with_file(&filename) {
            Ok((layer, guard)) => {
                startup_notices.push(format!("Flamegraph data will be written to: {filename}"));
                flame_guard = Some(guard);
                Some(layer.with_filter(make_profile_filter()))
            }
            Err(e) => {
                startup_errors.push(format!("Failed to create flamegraph layer: {e:?}"));
                None
            }
        }
    });
    tracing_subscriber::registry()
        .with(file_layer)
        .with(fmt_layer)
        .with(remote_tracing_layer)
        .with(console_layer)
        .with(chrome_layer)
        .with(flame_layer)
        .with(dial9_layer)
        .with(timing_layer)
        .init();
    for notice in startup_notices {
        tracing::warn!(target: NOTICE_TARGET, "{notice}");
    }
    for startup_error in startup_errors {
        // rcp-error-log-allow: startup_error is an already-rendered String, not an error chain
        tracing::error!("{startup_error}");
    }
    Ok(TracingGuards {
        chrome: chrome_guard,
        flame: flame_guard,
        timing: timing_guard,
    })
}

// the combined model covers both independent leaf pools, not five units per pool.
const DESCRIPTOR_UNITS_PER_OPERATION: u64 = 5;
const MAX_LEAF_OPERATIONS_PER_POOL: usize = 4096;

/// A remote endpoint's jointly resolved leaf, directory, and 3-host SSH tunnel admission.
///
/// Runtime setup installs `leaf_capacity` in both leaf pools before publishing this plan. The
/// directory counts reserve each endpoint's held descriptors through peer release. When a 3-host
/// destination requests direct SSH tunnels, `ssh_tunnels` caps local tunnel ownership to the
/// descriptor headroom left after data streams, fixed support descriptors, and at least one work
/// slot. An unknown soft limit permits only logical bounds and carries no descriptor-safety
/// guarantee.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RemoteResources {
    /// Observed soft `RLIMIT_NOFILE` descriptor limit, or `None` when unknown.
    pub soft_limit: Option<std::num::NonZeroU64>,
    /// Admitted per-pool leaf-operation capacity installed in both leaf pools.
    pub leaf_capacity: std::num::NonZeroUsize,
    /// Directory descriptor capacity reserved for normal parallel traversal.
    pub normal_directories: std::num::NonZeroUsize,
    /// Directory descriptor capacity held in reserve to guarantee forward progress.
    pub reserved_directories: std::num::NonZeroUsize,
    /// Admitted local SSH tunnel ceiling for a 3-host destination daemon (0 when not applicable).
    pub ssh_tunnels: usize,
}

impl RemoteResources {
    /// Resolve remote work bounds from one startup limit observation and resolved concurrency.
    ///
    /// # Errors
    ///
    /// Returns an error if `streams` or `pending` exceeds `tokio::sync::Semaphore::MAX_PERMITS`,
    /// if `soft_limit` lacks enough descriptor headroom for data connections, support reserve,
    /// SSH tunnel reserve, and at least one work slot, or if any computed capacity is zero.
    ///
    /// # Panics
    ///
    /// Panics if an admitted tunnel count or leaf-operation cap (`usize`) cannot be converted to
    /// `u64` (unreachable on 64-bit targets).
    pub fn for_limits(
        soft_limit: Option<std::num::NonZeroU64>,
        leaf_ceiling: std::num::NonZeroUsize,
        streams: std::num::NonZeroUsize,
        pending: std::num::NonZeroUsize,
        ssh_tunnels: usize,
    ) -> anyhow::Result<Self> {
        const SUPPORT_DESCRIPTORS: u64 = 32;
        // source: two data/ACL fds plus two classification/readlink fds per leaf slot.
        // destination: two data/metadata fds, one manifest fd, and one extra preparation fd
        // beyond the two-fd allowance for each directory lifetime.
        const LEAF_DESCRIPTORS: u64 = 4;
        // four leaf fds plus two normal and two reserved lifetimes, at two fds apiece.
        const DESCRIPTORS_PER_WORK_SLOT: u64 = LEAF_DESCRIPTORS + 2 * (2 + 2);
        // reserve one descriptor per active destination-owned SSH tunnel process defensively
        // (covers OS process handles / transient setup sockets in addition to SUPPORT_DESCRIPTORS).
        const DESCRIPTORS_PER_SSH_TUNNEL: u64 = 1;
        let maximum = tokio::sync::Semaphore::MAX_PERMITS;
        anyhow::ensure!(
            streams.get() <= maximum && pending.get() <= maximum,
            "remote concurrency exceeds semaphore capacity"
        );
        let requested = leaf_ceiling
            .get()
            .min(streams.get())
            .min(MAX_LEAF_OPERATIONS_PER_POOL);
        let requested_tunnels = ssh_tunnels.min(streams.get());
        let (leaf_capacity, normal, reserve, admitted_tunnels) = if let Some(soft) = soft_limit {
            let streams_u64 = u64::try_from(streams.get()).unwrap_or(u64::MAX);
            let min_tunnel_fds = if requested_tunnels > 0 {
                DESCRIPTORS_PER_SSH_TUNNEL
            } else {
                0
            };
            let base_available = soft
                .get()
                .saturating_sub(streams_u64)
                .saturating_sub(SUPPORT_DESCRIPTORS);
            let minimum = streams_u64
                .saturating_add(SUPPORT_DESCRIPTORS)
                .saturating_add(min_tunnel_fds)
                .saturating_add(DESCRIPTORS_PER_WORK_SLOT);
            let shortfall = minimum.saturating_sub(soft.get());
            anyhow::ensure!(
                base_available >= DESCRIPTORS_PER_WORK_SLOT + min_tunnel_fds,
                "insufficient remote descriptor headroom: soft RLIMIT_NOFILE={}, data connections={}, support reserve={SUPPORT_DESCRIPTORS}, ssh tunnel reserve={min_tunnel_fds}, minimum soft limit={minimum}, shortfall={shortfall}; reduce --max-connections or --max-files-in-flight, or configure a higher hard limit inherited by rcpd in the affected host's SSH session (ulimit -H -n / sshd session limits); changing only the local rcp shell limit does not change a remote daemon's limit",
                soft.get(),
                streams,
            );
            let admitted_tunnels = if requested_tunnels > 0 {
                let tunnel_budget =
                    (base_available - DESCRIPTORS_PER_WORK_SLOT) / DESCRIPTORS_PER_SSH_TUNNEL;
                let max_tunnels = usize::try_from(tunnel_budget).unwrap_or(usize::MAX);
                requested_tunnels.min(max_tunnels).max(1)
            } else {
                0
            };
            let tunnel_fds = u64::try_from(admitted_tunnels)
                .expect("admitted tunnel count fits in u64")
                .saturating_mul(DESCRIPTORS_PER_SSH_TUNNEL);
            let available = base_available - tunnel_fds;
            let work_capacity =
                usize::try_from(available / DESCRIPTORS_PER_WORK_SLOT).unwrap_or(usize::MAX);
            let leaf = requested.min(work_capacity);
            let leaf_u64 = u64::try_from(leaf).expect("the leaf-operation cap fits in u64");
            let groups = usize::try_from((available - LEAF_DESCRIPTORS * leaf_u64) / 2)
                .unwrap_or(usize::MAX);
            // a scanner can retain an ancestor path independently of pending file work.
            // split actual headroom between parallel traversal and its progress reserve.
            let normal = (groups / 2).min(maximum);
            (
                leaf,
                normal,
                (groups - normal).min(maximum),
                admitted_tunnels,
            )
        } else {
            let logical = pending
                .get()
                .saturating_add(streams.get())
                .saturating_mul(2)
                .min(maximum);
            (requested, logical, logical, requested_tunnels)
        };
        Ok(Self {
            soft_limit,
            leaf_capacity: std::num::NonZeroUsize::new(leaf_capacity)
                .context("remote leaf capacity is zero")?,
            normal_directories: std::num::NonZeroUsize::new(normal)
                .context("normal remote directory capacity is zero")?,
            reserved_directories: std::num::NonZeroUsize::new(reserve)
                .context("reserved remote directory capacity is zero")?,
            ssh_tunnels: admitted_tunnels,
        })
    }
}

/// The endpoint admission successfully installed during runtime setup.
///
/// Disabled admission leaves both leaf pools unconfigured; startup still raises the process limit.
/// A configured endpoint can have an unknown soft limit after explicit finite query fallback.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndpointAdmission {
    /// Leaf admission backpressure is disabled; both leaf pools remain unbounded.
    Disabled,
    /// Local endpoint admission configured with a per-pool leaf capacity.
    Configured {
        /// Observed soft `RLIMIT_NOFILE` limit, or `None` when unknown.
        soft_limit: Option<std::num::NonZeroU64>,
        /// Admitted per-pool leaf-operation capacity.
        leaf_capacity: std::num::NonZeroUsize,
    },
    /// Remote endpoint admission with jointly resolved leaf, directory, and tunnel bounds.
    Remote(RemoteResources),
}

/// Derive a conservative leaf-operation count from the process descriptor limit.
///
/// Local copy/link can overlap three known `OpenFile` descriptors during overwrite (source
/// classification, destination planning, and source data); the model reserves a fourth unit as
/// headroom for transient support use. Recursive rm/delete work can overlap one `PendingMeta`
/// classification descriptor. Dividing an 80%-of-soft-`RLIMIT_NOFILE` budget by those five units
/// gives the same admission count to each pool. Metadata-only tools can transiently hold two
/// descriptors per `PendingMeta` operation, but do not use the `OpenFile` path concurrently. This is a
/// heuristic for shipped tool workflows, not a hard process-wide ceiling: recursive directories and
/// process support descriptors are outside leaf admission. A nonzero soft limit gets at least one
/// operation so very small test/container limits do not silently disable backpressure.
fn descriptor_admission_limit(soft_limit: std::num::NonZeroU64) -> ConcurrencyLimit {
    let descriptor_budget = soft_limit.get().saturating_mul(8) / 10;
    let leaf_operation_limit = std::cmp::min(
        (descriptor_budget / DESCRIPTOR_UNITS_PER_OPERATION).max(1),
        MAX_LEAF_OPERATIONS_PER_POOL as u64,
    );
    ConcurrencyLimit::Limited(
        std::num::NonZeroUsize::new(
            usize::try_from(leaf_operation_limit).expect("the leaf-operation cap fits in usize"),
        )
        .expect("the nonzero soft limit produces a nonzero admission cap"),
    )
}

fn resolve_leaf_capacity(
    files_in_flight: ConcurrencyLimit,
    descriptor_limit: ConcurrencyLimit,
) -> ConcurrencyLimit {
    files_in_flight.meet(descriptor_limit)
}

#[derive(Debug, Eq, PartialEq)]
enum DescriptorClampVisibility {
    Notice,
    Verbose,
}

#[derive(Debug, Eq, PartialEq)]
struct DescriptorClampDiagnostic {
    visibility: DescriptorClampVisibility,
    message: String,
}

fn descriptor_clamp_diagnostic(
    files_in_flight: crate::ResolvedFilesInFlight,
    effective: ConcurrencyLimit,
) -> Option<DescriptorClampDiagnostic> {
    if files_in_flight.limit() == effective {
        return None;
    }
    let ConcurrencyLimit::Limited(effective) = effective else {
        return None;
    };
    let diagnostic = match (files_in_flight.source(), files_in_flight.limit()) {
        (crate::FilesInFlightSource::Automatic, requested) => DescriptorClampDiagnostic {
            visibility: DescriptorClampVisibility::Verbose,
            message: format!(
                "Automatic file admission was reduced by descriptor safety: requested={requested}, effective={}",
                ConcurrencyLimit::Limited(effective),
            ),
        },
        (crate::FilesInFlightSource::Explicit, ConcurrencyLimit::Limited(requested)) => {
            DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: format!(
                    "Requested --max-files-in-flight={requested}, but descriptor safety reduced endpoint file admission to {effective}"
                ),
            }
        }
        (
            crate::FilesInFlightSource::DeprecatedMaxOpenFiles,
            ConcurrencyLimit::Limited(requested),
        ) => DescriptorClampDiagnostic {
            visibility: DescriptorClampVisibility::Notice,
            message: format!(
                "Requested --max-open-files={requested}, but descriptor safety reduced endpoint file admission to {effective}"
            ),
        },
        (crate::FilesInFlightSource::DeprecatedMaxOpenFiles, ConcurrencyLimit::Unlimited) => {
            DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: format!(
                    "Requested unlimited file admission with --max-open-files=0, but descriptor safety reduced endpoint file admission to {effective}"
                ),
            }
        }
        (crate::FilesInFlightSource::Explicit, ConcurrencyLimit::Unlimited) => {
            DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: format!(
                    "Requested unlimited file admission with --max-files-in-flight=unlimited, but descriptor safety reduced endpoint file admission to {effective}"
                ),
            }
        }
    };
    Some(diagnostic)
}

fn configure_leaf_admission_limit(capacity: ConcurrencyLimit) -> anyhow::Result<()> {
    let capacity = match capacity {
        ConcurrencyLimit::Unlimited => None,
        ConcurrencyLimit::Limited(value) => Some(value),
    };
    throttle::try_set_admission_limits(capacity)
        .context("failed to configure runtime file admission")
}

fn resolve_soft_limit(
    throttle: &ThrottleConfig,
    get_soft_limit: impl FnOnce() -> Result<u64, std::io::Error>,
) -> anyhow::Result<Option<std::num::NonZeroU64>> {
    match get_soft_limit() {
        Ok(soft_limit) => {
            let soft_limit = std::num::NonZeroU64::new(soft_limit).context(
                "soft RLIMIT_NOFILE is zero; descriptor-safe file admission is impossible",
            )?;
            Ok(Some(soft_limit))
        }
        Err(error) => match (
            throttle.files_in_flight.source(),
            throttle.files_in_flight.limit(),
        ) {
            (
                source @ (crate::FilesInFlightSource::Explicit
                | crate::FilesInFlightSource::DeprecatedMaxOpenFiles),
                ConcurrencyLimit::Limited(limit),
            ) => {
                let option = match source {
                    crate::FilesInFlightSource::Explicit => "--max-files-in-flight",
                    crate::FilesInFlightSource::DeprecatedMaxOpenFiles => "--max-open-files",
                    crate::FilesInFlightSource::Automatic => unreachable!("matched above"),
                };
                tracing::warn!(
                    target: NOTICE_TARGET,
                    "Failed to query RLIMIT_NOFILE; using {option}={limit} as the endpoint file-admission ceiling without an independent descriptor-safety ceiling: {error:#}"
                );
                Ok(None)
            }
            _ => Err(error).context(
                "failed to query rlimit; automatic or unlimited file admission requires descriptor safety",
            ),
        },
    }
}

fn resolve_remote_admission(
    throttle: &ThrottleConfig,
    soft_limit: Option<std::num::NonZeroU64>,
    streams: std::num::NonZeroUsize,
    pending: std::num::NonZeroUsize,
    ssh_tunnels: usize,
) -> anyhow::Result<(
    EndpointAdmission,
    ConcurrencyLimit,
    Option<DescriptorClampDiagnostic>,
)> {
    let leaf_ceiling = match throttle.files_in_flight.limit() {
        ConcurrencyLimit::Limited(ceiling) => ceiling,
        ConcurrencyLimit::Unlimited => streams,
    };
    let resources =
        RemoteResources::for_limits(soft_limit, leaf_ceiling, streams, pending, ssh_tunnels)?;
    let leaf_capacity = ConcurrencyLimit::Limited(resources.leaf_capacity);
    tracing::info!(
        "Resolved remote admission: file_ceiling={:?}, source={:?}, streams={}, pending={}, ssh_tunnels={}/{}, soft_limit={:?}, open_file={}, pending_meta={}, normal_directories={}, reserved_directories={}",
        throttle.files_in_flight.limit(),
        throttle.files_in_flight.source(),
        streams,
        pending,
        resources.ssh_tunnels,
        ssh_tunnels,
        soft_limit,
        resources.leaf_capacity,
        resources.leaf_capacity,
        resources.normal_directories,
        resources.reserved_directories,
    );
    if soft_limit.is_none() {
        tracing::warn!(
            target: NOTICE_TARGET,
            "Remote descriptor headroom is unavailable; using bounded logical admission with {} leaf operations, {} normal directories, and {} reserved levels, without a descriptor-safety guarantee",
            resources.leaf_capacity,
            resources.normal_directories,
            resources.reserved_directories
        );
    } else if ssh_tunnels > 0 && resources.ssh_tunnels < ssh_tunnels.min(streams.get()) {
        tracing::warn!(
            target: NOTICE_TARGET,
            "Requested {} parallel SSH tunnels on destination, but descriptor safety reduced local SSH tunnel capacity to {}",
            ssh_tunnels,
            resources.ssh_tunnels
        );
    }
    // the resolved stream count already reflects the logical file and connection ceilings. Their
    // intersection is not a descriptor-safety clamp and must not produce another notice.
    let diagnostic = (soft_limit.is_some() && resources.leaf_capacity < streams)
        .then(|| descriptor_clamp_diagnostic(throttle.files_in_flight, leaf_capacity))
        .flatten();
    Ok((
        EndpointAdmission::Remote(resources),
        leaf_capacity,
        diagnostic,
    ))
}

fn configure_file_admission(
    throttle: &ThrottleConfig,
    get_soft_limit: impl FnOnce() -> Result<u64, std::io::Error>,
    configure_limit: impl FnOnce(ConcurrencyLimit) -> anyhow::Result<()>,
) -> anyhow::Result<EndpointAdmission> {
    if !throttle.apply_files_in_flight {
        return Ok(EndpointAdmission::Disabled);
    }
    let soft_limit = resolve_soft_limit(throttle, get_soft_limit)?;
    let (admission, leaf_capacity, diagnostic) = match throttle.admission_policy {
        AdmissionPolicy::Local => {
            let descriptor_limit =
                soft_limit.map_or(ConcurrencyLimit::Unlimited, descriptor_admission_limit);
            let leaf_capacity =
                resolve_leaf_capacity(throttle.files_in_flight.limit(), descriptor_limit);
            let ConcurrencyLimit::Limited(leaf) = leaf_capacity else {
                unreachable!(
                    "descriptor admission or explicit finite fallback supplies a finite ceiling"
                )
            };
            tracing::info!(
                "Resolved file admission: file_ceiling={:?}, source={:?}, descriptor_ceiling={:?}, open_file={:?}, pending_meta={:?}",
                throttle.files_in_flight.limit(),
                throttle.files_in_flight.source(),
                descriptor_limit,
                leaf_capacity,
                leaf_capacity,
            );
            (
                EndpointAdmission::Configured {
                    soft_limit,
                    leaf_capacity: leaf,
                },
                leaf_capacity,
                descriptor_clamp_diagnostic(throttle.files_in_flight, leaf_capacity),
            )
        }
        AdmissionPolicy::Remote {
            streams,
            pending,
            ssh_tunnels,
        } => resolve_remote_admission(throttle, soft_limit, streams, pending, ssh_tunnels)?,
    };
    if let Some(diagnostic) = diagnostic {
        match diagnostic.visibility {
            DescriptorClampVisibility::Notice => {
                tracing::warn!(target: NOTICE_TARGET, "{}", diagnostic.message);
            }
            DescriptorClampVisibility::Verbose => {
                tracing::info!("{}", diagnostic.message);
            }
        }
    }
    configure_limit(leaf_capacity)?;
    Ok(admission)
}

/// Owns the Tokio runtime and optional `dial9` recording session together so
/// runtime-before-recorder teardown holds by construction on every exit path.
///
/// Rust drops struct fields in declaration order, so declaring `runtime` before
/// `dial9_session` guarantees Tokio worker threads finish and drain their
/// thread-local buffers before [`crate::dial9_telemetry::Dial9RuntimeSession`]
/// flushes and seals the final trace segment, even on early returns.
pub(crate) struct BuiltRuntime {
    runtime: Option<tokio::runtime::Runtime>,
    dial9_session: Option<crate::dial9_telemetry::Dial9RuntimeSession>,
    admission: EndpointAdmission,
}

impl BuiltRuntime {
    pub(crate) fn runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime
            .as_ref()
            .expect("Tokio runtime is live until shutdown")
    }

    pub(crate) fn admission(&self) -> EndpointAdmission {
        self.admission
    }

    pub(crate) fn block_on<F>(&self, future: F) -> F::Output
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let runtime = self.runtime();
        match &self.dial9_session {
            Some(session) => session.block_on(runtime, future),
            None => runtime.block_on(future),
        }
    }

    /// Shut down the Tokio runtime with a bounded timeout, then flush and seal
    /// any active `dial9` recording session.
    pub(crate) fn shutdown_timeout(mut self, timeout: std::time::Duration) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(timeout);
        }
        if let Some(session) = self.dial9_session.take() {
            session.shutdown();
        }
    }
}

/// Build a multi-threaded tokio runtime configured per `runtime`, apply the
/// file-like work and descriptor-safe admission limits from `throttle`, and
/// start an optional `dial9` recording session.
///
/// File admission is validated before starting `dial9` so refused startups
/// (such as insufficient `RLIMIT_NOFILE`) leave no trace directory, startup
/// notice, or profiler signal handlers behind.
pub(crate) fn build_tokio_runtime(
    runtime: &RuntimeConfig,
    throttle: &ThrottleConfig,
    dial9: Option<&crate::dial9_telemetry::Dial9Config>,
    trace_identifier: &str,
) -> anyhow::Result<BuiltRuntime> {
    let soft_limit = raise_open_file_limit();
    let admission =
        configure_file_admission(throttle, || soft_limit, configure_leaf_admission_limit)?;
    let dial9_session = dial9
        .map(|config| crate::dial9_telemetry::Dial9RuntimeSession::start(config, trace_identifier))
        .transpose()?;
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    // shard the blocking queue to reduce contention between filesystem workers.
    // Tokio already applied any explicit environment override when creating the builder
    if std::env::var_os("TOKIO_UNSTABLE_SHARDED_BLOCKING_QUEUE").is_none() {
        builder.enable_sharded_blocking_queue();
    }
    if runtime.max_workers > 0 {
        builder.worker_threads(runtime.max_workers);
    }
    if runtime.max_blocking_threads > 0 {
        builder.max_blocking_threads(runtime.max_blocking_threads);
    }
    let runtime = match &dial9_session {
        Some(session) => session.attach_runtime(builder, trace_identifier)?,
        None => builder.build().context("failed to create Tokio runtime")?,
    };
    Ok(BuiltRuntime {
        runtime: Some(runtime),
        dial9_session,
        admission,
    })
}

#[cfg(test)]
mod default_leaf_operation_limit_tests {
    use super::*;

    #[derive(Clone, Default)]
    struct CapturedLogs(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    struct CapturedLogWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLogWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'writer> tracing_subscriber::fmt::MakeWriter<'writer> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'writer self) -> Self::Writer {
            CapturedLogWriter(self.0.clone())
        }
    }

    impl CapturedLogs {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[cfg(target_os = "linux")]
    const RLIMIT_CHILD_MARKER: &str = "RCP_TEST_RUNTIME_SETUP_RLIMIT_CHILD";
    #[cfg(target_os = "linux")]
    const RLIMIT_CHILD_MARKER_VALUE: &str = "raise-session-soft-limit-v1";
    #[cfg(target_os = "linux")]
    const RLIMIT_CHILD_SUCCESS: &str = "RCP_TEST_RUNTIME_SETUP_RLIMIT_CHILD:success";
    #[cfg(target_os = "linux")]
    const RLIMIT_CHILD_SKIP: &str = "RCP_TEST_RUNTIME_SETUP_RLIMIT_CHILD:skip";
    #[cfg(target_os = "linux")]
    const UNLIMITED_FILE_CEILING_CHILD_MARKER: &str =
        "RCP_TEST_RUNTIME_SETUP_UNLIMITED_FILE_CEILING_CHILD";
    #[cfg(target_os = "linux")]
    const UNLIMITED_FILE_CEILING_CHILD_MARKER_VALUE: &str =
        "uses-descriptor-safety-after-stale-admission-epoch-v1";
    #[cfg(target_os = "linux")]
    const UNLIMITED_FILE_CEILING_CHILD_SUCCESS: &str =
        "RCP_TEST_RUNTIME_SETUP_UNLIMITED_FILE_CEILING_CHILD:success";

    #[cfg(target_os = "linux")]
    fn nofile_limit() -> libc::rlimit {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // safety: `limit` is valid for writes and the return value is checked
        let result = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) };
        assert_eq!(
            result,
            0,
            "getrlimit failed: {:#}",
            std::io::Error::last_os_error()
        );
        limit
    }

    #[test]
    fn equal_descriptor_limits_do_not_require_a_setrlimit_call() {
        let limit = raise_soft_limit(
            libc::rlimit {
                rlim_cur: 256,
                rlim_max: 256,
            },
            |_| panic!("an unchanged limit must not require permission to set it"),
        );
        assert_eq!(limit, 256);
    }

    #[test]
    fn denied_descriptor_raise_retains_known_admission_and_reports_the_cause() {
        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let soft = raise_soft_limit(
                libc::rlimit {
                    rlim_cur: 256,
                    rlim_max: 512,
                },
                |requested| {
                    assert_eq!(requested.rlim_cur, 512);
                    assert_eq!(requested.rlim_max, 512);
                    Err(std::io::Error::from_raw_os_error(libc::EPERM))
                },
            );
            let admission = configure_file_admission(
                &ThrottleConfig {
                    files_in_flight: crate::ResolvedFilesInFlight::unlimited(),
                    ..ThrottleConfig::default()
                },
                || Ok(soft),
                |capacity| {
                    assert_eq!(
                        capacity,
                        ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(40).unwrap())
                    );
                    Ok(())
                },
            )
            .expect("a denied raise must still permit budgeting from the known soft limit");
            assert_eq!(
                admission,
                EndpointAdmission::Configured {
                    soft_limit: std::num::NonZeroU64::new(256),
                    leaf_capacity: std::num::NonZeroUsize::new(40).unwrap(),
                }
            );
        });
        let logs = captured.contents();
        assert!(logs.contains("rcp::notice"), "{logs}");
        assert!(logs.contains("256") && logs.contains("512"), "{logs}");
        assert!(
            logs.contains(&std::io::Error::from_raw_os_error(libc::EPERM).to_string()),
            "{logs}"
        );
    }

    #[test]
    fn configured_admission_reports_actual_installed_leaf_capacity() {
        let finite = |value| {
            crate::ResolvedFilesInFlight::explicit(std::num::NonZeroUsize::new(value).unwrap())
        };
        for (soft, files, leaf) in [
            (1024, finite(20), 20),
            (1024, finite(1000), 163),
            (1024, crate::ResolvedFilesInFlight::unlimited(), 163),
            (1_000_000, crate::ResolvedFilesInFlight::unlimited(), 4096),
            (1, finite(20), 1),
            (u64::MAX, crate::ResolvedFilesInFlight::unlimited(), 4096),
        ] {
            let throttle = ThrottleConfig {
                files_in_flight: files,
                ..Default::default()
            };
            let mut configured = None;
            let admission = configure_file_admission(
                &throttle,
                || Ok(soft),
                |capacity| {
                    configured = Some(capacity);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                configured,
                Some(ConcurrencyLimit::Limited(
                    std::num::NonZeroUsize::new(leaf).unwrap()
                ))
            );
            assert_eq!(
                admission,
                EndpointAdmission::Configured {
                    soft_limit: std::num::NonZeroU64::new(soft),
                    leaf_capacity: std::num::NonZeroUsize::new(leaf).unwrap(),
                }
            );
        }
    }

    #[test]
    fn rejected_admission_preserves_configuration_error() {
        let error = configure_file_admission(
            &ThrottleConfig::default(),
            || Ok(1024),
            |_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "configuration rejected",
                )
                .into())
            },
        )
        .expect_err("rejected configuration must not return a usable snapshot");
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn reserves_descriptor_headroom_for_each_leaf_operation() {
        let nonzero = |value| std::num::NonZeroU64::new(value).unwrap();
        assert_eq!(
            descriptor_admission_limit(nonzero(100)),
            ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(16).unwrap())
        );
        assert_eq!(
            descriptor_admission_limit(nonzero(4096)),
            ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(655).unwrap())
        );
        assert_eq!(
            descriptor_admission_limit(nonzero(1_000_000)),
            ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(4096).unwrap())
        );
        assert_eq!(
            descriptor_admission_limit(nonzero(u64::MAX)),
            ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(4096).unwrap())
        );
    }

    #[test]
    fn keeps_a_small_nonzero_limit_live() {
        let one = ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(1).unwrap());
        assert_eq!(
            descriptor_admission_limit(std::num::NonZeroU64::new(1).unwrap()),
            one
        );
        assert_eq!(
            descriptor_admission_limit(std::num::NonZeroU64::new(4).unwrap()),
            one
        );
    }

    #[test]
    fn file_and_descriptor_ceilings_are_intersected() {
        let limited =
            |value| ConcurrencyLimit::Limited(std::num::NonZeroUsize::new(value).unwrap());
        assert_eq!(resolve_leaf_capacity(limited(8), limited(40)), limited(8));
        assert_eq!(resolve_leaf_capacity(limited(80), limited(40)), limited(40));
        assert_eq!(
            resolve_leaf_capacity(ConcurrencyLimit::Unlimited, limited(40)),
            limited(40)
        );
        assert_eq!(
            resolve_leaf_capacity(limited(8), ConcurrencyLimit::Unlimited),
            limited(8)
        );
    }

    #[test]
    fn descriptor_clamp_diagnostics_preserve_file_limit_provenance() {
        let eight = std::num::NonZeroUsize::new(8).unwrap();
        let four = std::num::NonZeroUsize::new(4).unwrap();
        let effective = ConcurrencyLimit::Limited(four);
        assert_eq!(
            descriptor_clamp_diagnostic(
                crate::ResolvedFilesInFlight::legacy(eight.get()),
                effective
            ),
            Some(DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: "Requested --max-open-files=8, but descriptor safety reduced endpoint file admission to 4".to_string(),
            })
        );
        assert_eq!(
            descriptor_clamp_diagnostic(crate::ResolvedFilesInFlight::legacy(0), effective),
            Some(DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: "Requested unlimited file admission with --max-open-files=0, but descriptor safety reduced endpoint file admission to 4".to_string(),
            })
        );
        assert_eq!(
            descriptor_clamp_diagnostic(crate::ResolvedFilesInFlight::unlimited(), effective),
            Some(DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Notice,
                message: "Requested unlimited file admission with --max-files-in-flight=unlimited, but descriptor safety reduced endpoint file admission to 4".to_string(),
            })
        );
        assert_eq!(
            descriptor_clamp_diagnostic(
                crate::ResolvedFilesInFlight::automatic_with(eight), effective
            ),
            Some(DescriptorClampDiagnostic {
                visibility: DescriptorClampVisibility::Verbose,
                message: "Automatic file admission was reduced by descriptor safety: requested=8, effective=4".to_string(),
            })
        );
    }

    #[test]
    fn runtime_admission_setup_propagates_oversized_capacity() {
        let oversized = ConcurrencyLimit::Limited(
            std::num::NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).unwrap(),
        );

        let error = configure_leaf_admission_limit(oversized)
            .expect_err("oversized leaf admission must return an error");

        assert!(
            error
                .downcast_ref::<throttle::AdmissionCapacityError>()
                .is_some(),
            "runtime setup must preserve the typed throttle error: {error:#}"
        );
    }

    #[test]
    fn disabled_file_admission_does_not_query_or_configure_limits() {
        let throttle = ThrottleConfig {
            apply_files_in_flight: false,
            ..ThrottleConfig::default()
        };
        let mut queried = false;
        let mut configured = false;
        let admission = configure_file_admission(
            &throttle,
            || {
                queried = true;
                Err(std::io::Error::other(
                    "disabled admission must not query rlimit",
                ))
            },
            |_| {
                configured = true;
                Ok(())
            },
        )
        .expect("disabled file admission must not touch runtime admission state");

        assert_eq!(admission, EndpointAdmission::Disabled);
        assert!(!queried, "disabled file admission queried rlimit");
        assert!(
            !configured,
            "disabled file admission reconfigured throttle pools"
        );
    }

    #[test]
    fn finite_user_file_limits_recover_from_rlimit_query_failure() {
        let eight = std::num::NonZeroUsize::new(8).unwrap();
        let expected = ConcurrencyLimit::Limited(eight);
        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .without_time()
            .with_target(true)
            .with_max_level(tracing::Level::TRACE)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            for files_in_flight in [
                crate::ResolvedFilesInFlight::explicit(eight),
                crate::ResolvedFilesInFlight::forwarded_legacy(eight.get()),
            ] {
                let throttle = ThrottleConfig {
                    files_in_flight,
                    ..ThrottleConfig::default()
                };
                let mut configured = None;

                let admission = configure_file_admission(
                    &throttle,
                    || Err(std::io::Error::other("sentinel rlimit failure")),
                    |capacity| {
                        configured = Some(capacity);
                        Ok(())
                    },
                )
                .expect("a finite user ceiling must remain usable when getrlimit fails");

                assert_eq!(configured, Some(expected));
                assert_eq!(
                    admission,
                    EndpointAdmission::Configured {
                        soft_limit: None,
                        leaf_capacity: eight
                    }
                );
            }
        });

        let logs = captured.contents();
        for option in ["--max-files-in-flight=8", "--max-open-files=8"] {
            assert!(
                logs.lines().any(|line| {
                    line.contains(" WARN ")
                        && line.contains("rcp::notice")
                        && line.contains(option)
                        && line.contains("sentinel rlimit failure")
                }),
                "missing default-visible rlimit fallback notice for {option}: {logs}"
            );
        }
    }

    #[test]
    fn automatic_file_limit_does_not_bypass_rlimit_query_failure() {
        let mut configured = false;
        let error = configure_file_admission(
            &ThrottleConfig::default(),
            || Err(std::io::Error::other("sentinel rlimit failure")),
            |_| {
                configured = true;
                Ok(())
            },
        )
        .expect_err("an automatic ceiling must retain descriptor-safety validation");

        assert!(error.to_string().contains("failed to query rlimit"));
        assert!(
            !configured,
            "failed automatic validation configured admission"
        );
    }

    #[test]
    fn unlimited_file_limit_does_not_bypass_rlimit_query_failure() {
        let throttle = ThrottleConfig {
            files_in_flight: crate::ResolvedFilesInFlight::forwarded_legacy(0),
            ..ThrottleConfig::default()
        };
        let mut configured = false;
        let error = configure_file_admission(
            &throttle,
            || Err(std::io::Error::other("sentinel rlimit failure")),
            |_| {
                configured = true;
                Ok(())
            },
        )
        .expect_err("an unlimited ceiling must retain descriptor-safety validation");

        assert!(error.to_string().contains("failed to query rlimit"));
        assert!(
            !configured,
            "failed unlimited validation configured admission"
        );
    }

    #[test]
    fn zero_soft_descriptor_limit_fails_closed_for_every_file_policy() {
        let eight = std::num::NonZeroUsize::new(8).unwrap();
        for files_in_flight in [
            crate::ResolvedFilesInFlight::automatic_with(eight),
            crate::ResolvedFilesInFlight::explicit(eight),
            crate::ResolvedFilesInFlight::forwarded_legacy(0),
        ] {
            let throttle = ThrottleConfig {
                files_in_flight,
                ..ThrottleConfig::default()
            };
            let mut configured = false;
            let error = configure_file_admission(
                &throttle,
                || Ok(0),
                |_| {
                    configured = true;
                    Ok(())
                },
            )
            .expect_err("a zero soft descriptor limit must fail closed");

            assert!(error.to_string().contains("soft RLIMIT_NOFILE is zero"));
            assert!(!configured, "zero descriptor safety configured admission");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn build_tokio_runtime_unlimited_file_ceiling_uses_descriptor_safety_after_stale_epoch() {
        let is_child = std::env::var_os(UNLIMITED_FILE_CEILING_CHILD_MARKER).is_some_and(|value| {
            value == std::ffi::OsStr::new(UNLIMITED_FILE_CEILING_CHILD_MARKER_VALUE)
        });
        if !is_child {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime_setup::default_leaf_operation_limit_tests::build_tokio_runtime_unlimited_file_ceiling_uses_descriptor_safety_after_stale_epoch",
                    "--nocapture",
                ])
                .env(
                    UNLIMITED_FILE_CEILING_CHILD_MARKER,
                    UNLIMITED_FILE_CEILING_CHILD_MARKER_VALUE,
                )
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "child test failed:\n{stdout}\n{stderr}"
            );
            assert!(
                stdout.contains(UNLIMITED_FILE_CEILING_CHILD_SUCCESS)
                    || stderr.contains(UNLIMITED_FILE_CEILING_CHILD_SUCCESS),
                "child branch did not emit its sentinel:\n{stdout}\n{stderr}"
            );
            return;
        }
        let runtime = RuntimeConfig {
            max_workers: 1,
            max_blocking_threads: 1,
        };
        let old_limit = ThrottleConfig {
            files_in_flight: crate::ResolvedFilesInFlight::explicit(
                std::num::NonZeroUsize::new(1).unwrap(),
            ),
            ..ThrottleConfig::default()
        };
        let admission_runtime = build_tokio_runtime(&runtime, &old_limit, None, "")
            .expect("runtime setup must succeed");
        let (old_open_file, old_pending_meta) = admission_runtime.runtime().block_on(async {
            tokio::join!(
                throttle::open_file_permit(),
                throttle::pending_meta_permit()
            )
        });
        let unlimited_file_ceiling = ThrottleConfig {
            files_in_flight: crate::ResolvedFilesInFlight::unlimited(),
            ..ThrottleConfig::default()
        };
        drop(
            build_tokio_runtime(&runtime, &unlimited_file_ceiling, None, "")
                .expect("runtime setup must succeed"),
        );
        let (new_open_file, new_pending_meta) = admission_runtime.runtime().block_on(async {
            let open_file = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                throttle::open_file_permit(),
            )
            .await
            .expect("unlimited file ceiling must use descriptor safety instead of a stale OpenFile epoch");
            let pending_meta = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                throttle::pending_meta_permit(),
            )
            .await
            .expect("unlimited file ceiling must use descriptor safety instead of a stale PendingMeta epoch");
            (open_file, pending_meta)
        });
        drop((
            new_open_file,
            new_pending_meta,
            old_open_file,
            old_pending_meta,
        ));
        throttle::set_admission_limits(None);
        println!("{UNLIMITED_FILE_CEILING_CHILD_SUCCESS}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "isolated subprocess rlimit test exercising three admission policies end-to-end"
    )]
    fn runtime_raises_soft_limit_and_budgets_without_raising_file_concurrency() {
        const TARGET_SOFT_LIMIT: libc::rlim_t = 256;
        const TARGET_HARD_LIMIT: libc::rlim_t = 512;
        let is_child = std::env::var_os(RLIMIT_CHILD_MARKER)
            .is_some_and(|value| value == std::ffi::OsStr::new(RLIMIT_CHILD_MARKER_VALUE));
        if !is_child {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime_setup::default_leaf_operation_limit_tests::runtime_raises_soft_limit_and_budgets_without_raising_file_concurrency",
                    "--nocapture",
                ])
                .env(RLIMIT_CHILD_MARKER, RLIMIT_CHILD_MARKER_VALUE)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "child test failed:\n{stdout}\n{stderr}"
            );
            assert!(
                stdout.contains(RLIMIT_CHILD_SUCCESS)
                    || stderr.contains(RLIMIT_CHILD_SUCCESS)
                    || stdout.contains(RLIMIT_CHILD_SKIP)
                    || stderr.contains(RLIMIT_CHILD_SKIP),
                "child branch did not emit its sentinel:\n{stdout}\n{stderr}"
            );
            return;
        }
        let original = nofile_limit();
        if original.rlim_max < TARGET_HARD_LIMIT {
            eprintln!(
                "{RLIMIT_CHILD_SKIP}: current={} hard={}",
                original.rlim_cur, original.rlim_max
            );
            return;
        }
        let runtime = RuntimeConfig {
            max_workers: 1,
            max_blocking_threads: 1,
        };
        let eight = std::num::NonZeroUsize::new(8).unwrap();
        for (files_in_flight, admission_policy, capacity) in [
            (
                crate::ResolvedFilesInFlight::unlimited(),
                AdmissionPolicy::Local,
                81,
            ),
            (
                crate::ResolvedFilesInFlight::explicit(eight),
                AdmissionPolicy::Local,
                8,
            ),
            (
                crate::ResolvedFilesInFlight::explicit(eight),
                AdmissionPolicy::Remote {
                    streams: eight,
                    pending: std::num::NonZeroUsize::new(32).unwrap(),
                    ssh_tunnels: 0,
                },
                8,
            ),
        ] {
            let lowered = libc::rlimit {
                rlim_cur: TARGET_SOFT_LIMIT,
                rlim_max: TARGET_HARD_LIMIT,
            };
            // SAFETY: `lowered` is a valid initialized rlimit affecting only this isolated child process
            let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const lowered) };
            assert_eq!(rc, 0);
            let throttle = ThrottleConfig {
                files_in_flight,
                admission_policy,
                ..ThrottleConfig::default()
            };
            let built = build_tokio_runtime(&runtime, &throttle, None, "")
                .expect("runtime setup must succeed");
            let admission = built.admission();
            let runtime = built.runtime();
            let after = nofile_limit();
            assert_eq!(
                after.rlim_cur, TARGET_HARD_LIMIT,
                "startup must raise the soft limit"
            );
            assert_eq!(
                after.rlim_max, TARGET_HARD_LIMIT,
                "startup must preserve the hard limit"
            );
            let (soft_limit, leaf_capacity) = match admission {
                EndpointAdmission::Configured {
                    soft_limit,
                    leaf_capacity,
                } => (soft_limit, leaf_capacity),
                EndpointAdmission::Remote(resources) => {
                    (resources.soft_limit, resources.leaf_capacity)
                }
                EndpointAdmission::Disabled => panic!("file admission must remain enabled"),
            };
            assert_eq!(soft_limit.unwrap().get(), 512);
            assert_eq!(leaf_capacity.get(), capacity);
            let (open_files, pending_meta) = runtime
                .block_on(async {
                    tokio::time::timeout(std::time::Duration::from_secs(3), async {
                        let mut open_files = Vec::with_capacity(capacity);
                        let mut pending_meta = Vec::with_capacity(capacity);
                        for _ in 0..capacity {
                            open_files.push(throttle::open_file_permit().await);
                        }
                        for _ in 0..capacity {
                            pending_meta.push(throttle::pending_meta_permit().await);
                        }
                        assert!(
                            tokio::time::timeout(
                                std::time::Duration::from_millis(50),
                                throttle::open_file_permit(),
                            )
                            .await
                            .is_err(),
                            "OpenFile admission must wait at the resolved capacity"
                        );
                        assert!(
                            tokio::time::timeout(
                                std::time::Duration::from_millis(50),
                                throttle::pending_meta_permit(),
                            )
                            .await
                            .is_err(),
                            "PendingMeta admission must wait at the resolved capacity"
                        );
                        (open_files, pending_meta)
                    })
                    .await
                })
                .expect("derived admission boundary must complete within its watchdog");
            drop((open_files, pending_meta));
            throttle::set_admission_limits(None);
        }
        println!("{RLIMIT_CHILD_SUCCESS}");
    }
}

/// Spawn the ops/iops throttle replenisher tasks onto `runtime` if the
/// throttles are enabled.
///
/// When `auto_meta` is set, the ops-throttle is forced to a fixed 100ms
/// replenish interval (matching the constant the auto-meta adapter uses
/// when converting `Decision::rate_per_sec` → tokens-per-interval) *and*
/// is bootstrapped even if `--ops-throttle` was zero. That way:
///
/// 1. a future rate-aware controller's `rate_per_sec: Some(_)` decisions
///    actually gate ops instead of silently no-opping;
/// 2. the adapter's 100ms conversion assumption matches the thread's
///    real interval, regardless of the user's static `--ops-throttle`
///    value.
pub(crate) fn spawn_throttle_replenishers(
    runtime: &tokio::runtime::Runtime,
    throttle: &ThrottleConfig,
    trace_identifier: &str,
) {
    fn get_replenish_interval(replenish: usize) -> (usize, std::time::Duration) {
        let mut replenish = replenish;
        let mut interval = std::time::Duration::from_secs(1);
        while replenish > 100 && interval > std::time::Duration::from_millis(1) {
            replenish /= 10;
            interval /= 10;
        }
        (replenish, interval)
    }
    let auto_meta_on = throttle.auto_meta.is_some();
    if auto_meta_on {
        // Force the fixed 100ms cadence the adapter assumes. Bootstrap
        // with at least 1 token so `setup()` enables the semaphore; if
        // the user didn't pass `--ops-throttle`, immediately disable —
        // the adapter re-enables only when a rate decision arrives.
        let interval = std::time::Duration::from_millis(100);
        let initial_replenish = throttle.ops_throttle / 10;
        throttle::init_ops_tokens(initial_replenish.max(1));
        if throttle.ops_throttle == 0 {
            throttle::disable_ops_throttle();
        }
        runtime.spawn(throttle::run_ops_replenish_thread(
            initial_replenish,
            interval,
        ));
    } else if throttle.ops_throttle > 0 {
        let (replenish, interval) = get_replenish_interval(throttle.ops_throttle);
        throttle::init_ops_tokens(replenish);
        runtime.spawn(throttle::run_ops_replenish_thread(replenish, interval));
    }
    if throttle.iops_throttle > 0 {
        let (replenish, interval) = get_replenish_interval(throttle.iops_throttle);
        throttle::init_iops_tokens(replenish);
        runtime.spawn(throttle::run_iops_replenish_thread(replenish, interval));
    }
    if let Some(auto) = throttle.auto_meta {
        spawn_auto_meta_throttle(
            runtime,
            auto,
            throttle.histogram_enabled,
            throttle.histogram_log_path.as_deref(),
            throttle.histogram_interval,
            trace_identifier,
        );
    }
}

/// Compute the per-tool resolved log path by inserting `trace_identifier`
/// between the user-supplied stem and extension. Mirrors the
/// `chrome_trace_prefix` convention so master and rcpds don't collide on
/// localhost runs.
///
/// Handles three edge cases consistently with the validator:
/// - bare filename (`foo.hdr`): parent → `.`
/// - no extension (`foo`): extension → `hdr`
/// - no stem (`.hidden`): stem → `auto-meta`
///
/// Non-UTF-8 stem and extension components (valid on Unix) are preserved
/// unchanged; only genuinely absent components fall back to defaults.
fn resolve_log_path(path: &std::path::Path, trace_identifier: &str) -> std::path::PathBuf {
    let parent = match path.parent() {
        Some(p) if p.as_os_str().is_empty() => std::path::Path::new("."),
        Some(p) => p,
        None => std::path::Path::new("."),
    };
    let mut name: std::ffi::OsString = path.file_stem().map_or_else(
        || std::ffi::OsString::from("auto-meta"),
        std::ffi::OsStr::to_os_string,
    );
    name.push(".");
    name.push(trace_identifier);
    name.push(".");
    match path.extension() {
        Some(e) => name.push(e),
        None => name.push("hdr"),
    }
    parent.join(name)
}

/// Verify the resolved histogram log path can actually be opened for
/// writing. Called from [`crate::run`] before any work begins so a typo or
/// permission issue surfaces as a configuration error rather than a
/// silent warning at runtime.
///
/// The check creates+truncates the file (matching what the logger
/// task does later) so it catches "exists as a directory", "exists
/// as an unwritable file", and most permission issues. The logger's
/// own open later in startup will reuse the same path; the double-
/// open is harmless (the logger truncates again).
pub(crate) fn validate_histogram_log_target(
    throttle: &ThrottleConfig,
    trace_identifier: &str,
) -> Result<(), String> {
    let Some(path) = &throttle.histogram_log_path else {
        return Ok(());
    };
    if path.is_dir() {
        return Err(format!(
            "--auto-meta-histogram-log {path:?} is a directory; expected a file path",
        ));
    }
    if path.file_name().is_none() {
        return Err(format!(
            "--auto-meta-histogram-log {path:?} has no filename component",
        ));
    }
    let resolved = resolve_log_path(path, trace_identifier);
    let mut open_options = std::fs::OpenOptions::new();
    open_options.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open_options.custom_flags(libc::O_NOFOLLOW);
    }
    match open_options.open(&resolved) {
        Ok(_) => Ok(()),
        Err(err) => {
            // ELOOP from O_NOFOLLOW reads as "too many levels of symbolic links"
            // — make it explicit that this rejection is intentional security.
            #[cfg(unix)]
            let context = if err.raw_os_error() == Some(libc::ELOOP) {
                " (resolved path is a symlink, which would let a local attacker hijack the write)"
            } else {
                ""
            };
            #[cfg(not(unix))]
            let context = "";
            Err(format!(
                "--auto-meta-histogram-log cannot create resolved path {resolved:?}: {err:#}{context}",
            ))
        }
    }
}

/// Stable label for a `(Side, MetadataOp)` controller.
///
/// Naming rule:
/// - **Lookups** (`Stat`, `ReadLink`) happen on either filesystem, so
///   the label always carries an explicit `src-` / `dst-` prefix to
///   disambiguate. Example: `src-stat`, `dst-read-link`.
/// - **Mutations and `open(O_CREAT)`** only ever occur on the
///   destination side (sources are immutable in copy/cmp/link/rm).
///   These labels drop the side prefix entirely. Example: `mkdir`,
///   `unlink`, `rmdir`, `hard-link`, `symlink`, `chmod`, `open-create`.
///
/// The result: single-filesystem tools like `rrm` show clean labels
/// (`src-stat`, `unlink`, `rmdir`) instead of the prior misleading
/// `meta-src` / `meta-dst` framing — there is no second filesystem to
/// distinguish from. Dual-filesystem tools (rcp, rcmp, rlink) still
/// disambiguate the two stat / read-link controllers cleanly.
///
/// Implemented as a `const fn` over a fixed match table so the label
/// set is a compile-time constant — no allocation, no `Box::leak`, and
/// no per-`run()` accumulation when callers invoke the runtime more
/// than once in a single process.
const fn unit_label(side: congestion::Side, op: congestion::MetadataOp) -> &'static str {
    use congestion::MetadataOp::{
        Chmod, HardLink, MkDir, OpenCreate, ReadLink, RmDir, Stat, Symlink, Unlink,
    };
    use congestion::Side::{Destination, Source};
    match (side, op) {
        // Lookups: prefix with side because both sides exercise them.
        (Source, Stat) => "src-stat",
        (Destination, Stat) => "dst-stat",
        (Source, ReadLink) => "src-read-link",
        (Destination, ReadLink) => "dst-read-link",
        // Destination-only ops: no prefix in the active case. The
        // (Source, op) slot is wired but never sees a sample under
        // normal operation; the renderer hides it. The `src-` label is
        // kept so any debugging surface still disambiguates the slot
        // from the active destination one if it ever fires.
        (Destination, MkDir) => "mkdir",
        (Source, MkDir) => "src-mkdir",
        (Destination, RmDir) => "rmdir",
        (Source, RmDir) => "src-rmdir",
        (Destination, Unlink) => "unlink",
        (Source, Unlink) => "src-unlink",
        (Destination, HardLink) => "hard-link",
        (Source, HardLink) => "src-hard-link",
        (Destination, Symlink) => "symlink",
        (Source, Symlink) => "src-symlink",
        (Destination, Chmod) => "chmod",
        (Source, Chmod) => "src-chmod",
        (Destination, OpenCreate) => "open-create",
        (Source, OpenCreate) => "src-open-create",
    }
}

fn build_histogram_header(
    auto: &AutoMetaThrottleConfig,
    tool_name: &str,
    snapshot_interval: std::time::Duration,
) -> congestion::format::LogHeader {
    use congestion::format::{AutoMetaSnapshot, HdrSnapshot, LogHeader, UnitLabel};
    let hostname = crate::host::current().name_or_unknown().to_string();
    let mut unit_labels = Vec::with_capacity(congestion::N_META_RESOURCES);
    for &side in &congestion::Side::ALL {
        for &op in &congestion::MetadataOp::ALL {
            unit_labels.push(UnitLabel {
                side: side as u8,
                op: op as u8,
                label: unit_label(side, op).to_string(),
            });
        }
    }
    LogHeader {
        format_version: congestion::format::FORMAT_VERSION,
        tool: tool_name.to_string(),
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        hostname,
        pid: std::process::id(),
        start_unix_micros: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX)),
        snapshot_interval_micros: u64::try_from(snapshot_interval.as_micros()).unwrap_or(u64::MAX),
        auto_meta: AutoMetaSnapshot {
            initial_cwnd: auto.initial_cwnd,
            min_cwnd: auto.min_cwnd,
            max_cwnd: auto.max_cwnd,
            alpha: auto.alpha,
            beta: auto.beta,
            increase_step: auto.increase_step,
            decrease_step: auto.decrease_step,
            baseline_percentile: auto.baseline_percentile,
            current_percentile: auto.current_percentile,
            long_window_micros: u64::try_from(auto.long_window.as_micros()).unwrap_or(u64::MAX),
            short_window_micros: u64::try_from(auto.short_window.as_micros()).unwrap_or(u64::MAX),
            tick_interval_micros: u64::try_from(auto.tick_interval.as_micros()).unwrap_or(u64::MAX),
        },
        hdr: HdrSnapshot {
            lowest_discernible_micros: congestion::HDR_LOWEST_DISCERNIBLE_MICROS,
            highest_trackable_micros: congestion::HDR_HIGHEST_TRACKABLE_MICROS,
            significant_figures: congestion::HDR_SIGNIFICANT_FIGURES,
            unit: "microseconds".into(),
        },
        unit_labels,
    }
}

/// Wire up the adaptive metadata-ops control loops — one per
/// `(Side, MetadataOp)` pair (18 in total):
///
/// 1. Seed every resource's `OPS_IN_FLIGHT_LIMIT_*` semaphore with the
///    controller's initial cwnd so the first probe on any resource
///    finds a permit available.
/// 2. Install one `RoutingSink` that fans metadata samples out to per-
///    `(side, op)` channels, each consumed by its own
///    `ControlUnit<RatioController>`. Each syscall on each side gets
///    an independent latency baseline and an independent cwnd, so a
///    saturated `unlink` path doesn't drag down `stat` (or vice versa).
/// 3. Spawn one combined adapter/monitor task per resource. By
///    convention `(Destination, Stat)` is the rate-driver — the global
///    `OPS_THROTTLE` is shared, so only one adapter may translate rate
///    decisions; all others apply concurrency only. The current
///    `RatioController` doesn't emit rate decisions, so the choice is
///    forward-looking.
/// 4. Each adapter exits cleanly when its control unit stops
///    publishing decisions, so they don't leak as unbounded background
///    loops.
///
fn build_ratio_controller(auto: AutoMetaThrottleConfig) -> congestion::RatioController {
    congestion::RatioController::new(congestion::RatioConfig {
        initial_cwnd: auto.initial_cwnd,
        min_cwnd: auto.min_cwnd,
        max_cwnd: auto.max_cwnd,
        alpha: auto.alpha,
        beta: auto.beta,
        increase_step: auto.increase_step,
        decrease_step: auto.decrease_step,
        baseline_percentile: auto.baseline_percentile,
        current_percentile: auto.current_percentile,
        long_window: auto.long_window,
        short_window: auto.short_window,
    })
}

fn spawn_histogram_logger(
    runtime: &tokio::runtime::Runtime,
    auto: &AutoMetaThrottleConfig,
    resolved_log_path: Option<std::path::PathBuf>,
    histogram_interval: std::time::Duration,
    trace_identifier: &str,
    logger_units: Vec<histogram_logger::LoggerUnit>,
) {
    let header = build_histogram_header(auto, trace_identifier, histogram_interval);
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    store_logger_cancel(cancel_tx);
    // Snapshot the global PROGRESS counters into JSON each tick so
    // the binary log carries throughput/files-copied alongside the
    // latency distributions — readers can time-align them via the
    // shared unix_micros field. Encoding can't realistically fail
    // for this struct shape, but on the off chance it does we log
    // and return an empty Vec — the logger treats empty as "skip
    // this tick" rather than writing a record readers can't parse.
    let progress_source: histogram_logger::ProgressSource = Box::new(|| {
        let snapshot = progress::SerializableProgress::from(&*PROGRESS);
        serde_json::to_vec(&snapshot).unwrap_or_else(|err| {
            tracing::warn!(
                "histogram-logger: SerializableProgress JSON encode failed: {err:#}; \
                 dropping this tick's progress record"
            );
            Vec::new()
        })
    });
    let handle = runtime.spawn(histogram_logger::run_logger(
        histogram_logger::LoggerConfig {
            interval: histogram_interval,
            log_path: resolved_log_path,
            header,
            progress_source: Some(progress_source),
        },
        logger_units,
        cancel_rx,
    ));
    store_logger_handle(handle);
}

fn register_slot_histogram(
    label: &'static str,
    side: congestion::Side,
    op: congestion::MetadataOp,
    accumulator: std::sync::Arc<std::sync::Mutex<congestion::HistogramAccumulator>>,
    histogram_interval: std::time::Duration,
) -> histogram_logger::LoggerUnit {
    let (snap_tx, snap_rx) = tokio::sync::watch::channel(
        hdrhistogram::Histogram::<u64>::new_with_bounds(
            congestion::HDR_LOWEST_DISCERNIBLE_MICROS,
            congestion::HDR_HIGHEST_TRACKABLE_MICROS,
            congestion::HDR_SIGNIFICANT_FIGURES,
        )
        .expect("histogram bounds valid"),
    );
    observability::register_histogram(label, snap_rx, histogram_interval);
    histogram_logger::LoggerUnit {
        label,
        side,
        op,
        accumulator,
        snapshot_tx: snap_tx,
    }
}

/// Only one auto-meta config is supported per process. If a sample sink
/// was already installed, it is silently replaced.
fn spawn_auto_meta_throttle(
    runtime: &tokio::runtime::Runtime,
    auto: AutoMetaThrottleConfig,
    histogram_enabled: bool,
    histogram_log_path: Option<&std::path::Path>,
    histogram_interval: std::time::Duration,
    trace_identifier: &str,
) {
    struct Slot {
        label: &'static str,
        side: congestion::Side,
        op: congestion::MetadataOp,
        sample_rx: tokio::sync::mpsc::Receiver<congestion::Sample>,
        apply_rate: bool,
        accumulator: Option<std::sync::Arc<std::sync::Mutex<congestion::HistogramAccumulator>>>,
    }
    let initial_cwnd = auto
        .initial_cwnd
        .clamp(auto.min_cwnd.max(1), auto.max_cwnd.max(1));
    let histogram_active = histogram_enabled || histogram_log_path.is_some();
    // Per-tool log path: each rcpd / master writes to its own file by
    // suffixing trace_identifier on the user-supplied path, mirroring
    // chrome_trace_prefix's convention.
    let resolved_log_path = histogram_log_path.map(|p| resolve_log_path(p, trace_identifier));

    // Build receivers + accumulators in parallel arrays so we can pass
    // each accumulator both to a ControlUnit and to a LoggerUnit.
    let mut builder = congestion::RoutingSinkBuilder::new();
    let mut slots: Vec<Slot> = Vec::with_capacity(congestion::N_META_RESOURCES);
    for &side in &congestion::Side::ALL {
        for &op in &congestion::MetadataOp::ALL {
            let resource = walk::meta_resource(side, op);
            throttle::set_max_ops_in_flight(resource, initial_cwnd as usize);
            let rx = builder.metadata_receiver(side, op);
            let apply_rate = matches!(
                (side, op),
                (congestion::Side::Destination, congestion::MetadataOp::Stat),
            );
            let accumulator = histogram_active.then(|| {
                let acc = std::sync::Arc::new(std::sync::Mutex::new(
                    congestion::HistogramAccumulator::new(),
                ));
                builder.metadata_histogram(side, op, acc.clone());
                acc
            });
            slots.push(Slot {
                label: unit_label(side, op),
                side,
                op,
                sample_rx: rx,
                apply_rate,
                accumulator,
            });
        }
    }
    let sink = std::sync::Arc::new(builder.build());
    congestion::install_sample_sink(sink.clone());

    // Per-unit watch senders for the live histogram panel; collected into
    // a parallel vec so we can also build the logger's `LoggerUnit` list.
    let mut logger_units: Vec<histogram_logger::LoggerUnit> = Vec::new();
    for slot in slots {
        let controller = build_ratio_controller(auto);
        let (unit, decision_rx, snapshot_rx) = congestion::ControlUnit::new(
            slot.label,
            controller,
            slot.sample_rx,
            auto.tick_interval,
        );
        observability::register_unit(slot.label, snapshot_rx);
        if let Some(acc) = slot.accumulator {
            logger_units.push(register_slot_histogram(
                slot.label,
                slot.side,
                slot.op,
                acc,
                histogram_interval,
            ));
        }
        runtime.spawn(unit.run());
        runtime.spawn(auto_meta::run_adapter(
            walk::meta_resource(slot.side, slot.op),
            slot.apply_rate,
            decision_rx,
            sink.clone(),
        ));
    }

    if histogram_active {
        spawn_histogram_logger(
            runtime,
            &auto,
            resolved_log_path,
            histogram_interval,
            trace_identifier,
            logger_units,
        );
    }

    tracing::info!(
        "auto-meta-throttle enabled (per-(side, op) controllers, {} total): \
         initial_cwnd={}, max_cwnd={}, alpha={}, beta={}, \
         baseline_percentile={}, current_percentile={}, \
         long_window={:?}, short_window={:?}, tick={:?}, \
         histograms={}",
        congestion::N_META_RESOURCES,
        auto.initial_cwnd,
        auto.max_cwnd,
        auto.alpha,
        auto.beta,
        auto.baseline_percentile,
        auto.current_percentile,
        auto.long_window,
        auto.short_window,
        auto.tick_interval,
        histogram_active,
    );
}

#[cfg(test)]
mod remote_admission_tests {
    use super::*;

    fn nonzero(value: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(value).unwrap()
    }

    fn config(files: crate::ResolvedFilesInFlight, streams: usize) -> ThrottleConfig {
        ThrottleConfig {
            files_in_flight: files,
            admission_policy: crate::AdmissionPolicy::Remote {
                streams: nonzero(streams),
                pending: nonzero(streams * 4),
                ssh_tunnels: 0,
            },
            ..Default::default()
        }
    }

    #[test]
    fn larger_file_requests_preserve_remote_directory_capacity() {
        for files in [
            crate::ResolvedFilesInFlight::explicit(nonzero(20)),
            crate::ResolvedFilesInFlight::explicit(nonzero(163)),
            crate::ResolvedFilesInFlight::explicit(nonzero(200)),
            crate::ResolvedFilesInFlight::unlimited(),
        ] {
            let mut installed = None;
            let admission = configure_file_admission(
                &config(files, 20),
                || Ok(1024),
                |capacity| {
                    installed = Some(capacity);
                    Ok(())
                },
            )
            .unwrap();
            let EndpointAdmission::Remote(resources) = admission else {
                panic!("remote setup returned local admission");
            };
            assert_eq!(installed, Some(ConcurrencyLimit::Limited(nonzero(20))));
            assert_eq!(resources.leaf_capacity.get(), 20);
            assert_eq!(resources.normal_directories.get(), 223);
            assert_eq!(resources.reserved_directories.get(), 223);
        }
    }

    #[test]
    fn known_remote_headroom_supports_normal_ancestors_independently_of_pending_files() {
        for (soft, streams, normal, reserve) in [
            (1024, 4, 243, 243),
            (1024, 8, 238, 238),
            (1024, 20, 223, 223),
            (1025, 4, 243, 243),
            (1026, 4, 243, 244),
        ] {
            for pending in [streams, streams * 4, streams * 16] {
                let mut configuration = config(
                    crate::ResolvedFilesInFlight::explicit(nonzero(streams)),
                    streams,
                );
                configuration.admission_policy = crate::AdmissionPolicy::Remote {
                    streams: nonzero(streams),
                    pending: nonzero(pending),
                    ssh_tunnels: 0,
                };
                let mut installed = None;
                let admission = configure_file_admission(
                    &configuration,
                    || Ok(soft),
                    |capacity| {
                        installed = Some(capacity);
                        Ok(())
                    },
                )
                .unwrap();
                let EndpointAdmission::Remote(resources) = admission else {
                    panic!("remote setup returned local admission");
                };
                assert_eq!(installed, Some(ConcurrencyLimit::Limited(nonzero(streams))));
                assert_eq!(resources.leaf_capacity.get(), streams);
                assert_eq!(
                    resources.normal_directories.get(),
                    normal,
                    "soft={soft}, streams={streams}, pending={pending}"
                );
                assert_eq!(
                    resources.reserved_directories.get(),
                    reserve,
                    "soft={soft}, streams={streams}, pending={pending}"
                );
                assert!(normal >= 2 * streams && reserve >= 2 * streams);
                let charged = 4 * streams + 2 * (normal + reserve) + streams + 32;
                let soft_usize = usize::try_from(soft).unwrap();
                assert!(charged <= soft_usize);
                assert!(
                    soft_usize - charged <= 1,
                    "only an odd descriptor can remain unassigned"
                );
            }
        }
    }

    #[test]
    fn remote_setup_preserves_scan_and_reserve_capacity_at_low_limits() {
        for (soft, streams, leaf, normal, reserve) in [
            (1024, 100, 74, 149, 149),
            (1024, 200, 66, 132, 132),
            (1024, 400, 49, 99, 99),
            (160, 20, 9, 18, 18),
            (128, 20, 6, 13, 13),
        ] {
            let mut installed = None;
            let admission = configure_file_admission(
                &config(crate::ResolvedFilesInFlight::unlimited(), streams),
                || Ok(soft),
                |capacity| {
                    installed = Some(capacity);
                    Ok(())
                },
            )
            .unwrap();
            let EndpointAdmission::Remote(resources) = admission else {
                panic!("remote setup returned local admission");
            };
            assert_eq!(installed, Some(ConcurrencyLimit::Limited(nonzero(leaf))));
            assert_eq!(resources.normal_directories.get(), normal);
            assert_eq!(resources.reserved_directories.get(), reserve);
            assert!(normal >= 2 * leaf);
            assert!(reserve >= 2 * leaf);
            assert!(
                4 * leaf + 2 * (normal + reserve) + streams + 32 <= usize::try_from(soft).unwrap()
            );
        }
    }

    #[test]
    fn impossible_remote_socket_budget_fails_before_installing_pools() {
        let mut configured = false;
        let error = configure_file_admission(
            &config(crate::ResolvedFilesInFlight::unlimited(), 100),
            || Ok(128),
            |_| {
                configured = true;
                Ok(())
            },
        )
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains("128") && message.contains("100"),
            "{message}"
        );
        assert!(message.contains("--max-connections"), "{message}");
        assert!(message.contains("minimum soft limit=144"), "{message}");
        assert!(message.contains("shortfall=16"), "{message}");
        assert!(message.contains("SSH session"), "{message}");
        assert!(!configured);
    }

    #[test]
    fn unknown_remote_limit_preserves_bounded_logical_traversal() {
        let mut installed = None;
        let admission = configure_file_admission(
            &config(crate::ResolvedFilesInFlight::explicit(nonzero(20)), 20),
            || Err(std::io::Error::other("limit unavailable")),
            |capacity| {
                installed = Some(capacity);
                Ok(())
            },
        )
        .unwrap();
        let EndpointAdmission::Remote(resources) = admission else {
            panic!("remote setup returned local admission");
        };
        assert_eq!(installed, Some(ConcurrencyLimit::Limited(nonzero(20))));
        assert_eq!(resources.soft_limit, None);
        assert_eq!(resources.normal_directories.get(), 200);
        assert_eq!(resources.reserved_directories.get(), 200);
    }

    #[test]
    fn unknown_remote_limit_still_rejects_automatic_and_unlimited_requests() {
        for files in [
            crate::ResolvedFilesInFlight::automatic_with(nonzero(20)),
            crate::ResolvedFilesInFlight::unlimited(),
        ] {
            let result = configure_file_admission(
                &config(files, 20),
                || Err(std::io::Error::other("limit unavailable")),
                |_| panic!("unsubstantiated admission configured pools"),
            );
            assert!(result.is_err());
        }
    }

    #[test]
    fn remote_resource_arithmetic_remains_bounded_at_extreme_capacities() {
        let maximum = tokio::sync::Semaphore::MAX_PERMITS;
        let resources = RemoteResources::for_limits(
            std::num::NonZeroU64::new(u64::MAX),
            nonzero(usize::MAX),
            nonzero(maximum),
            nonzero(maximum),
            0,
        )
        .unwrap();
        assert_eq!(resources.leaf_capacity.get(), 4096);
        assert!(resources.normal_directories.get() <= maximum);
        assert!(resources.reserved_directories.get() <= maximum);
        let unknown = RemoteResources::for_limits(
            None,
            nonzero(usize::MAX),
            nonzero(maximum),
            nonzero(maximum),
            0,
        )
        .unwrap();
        assert_eq!(unknown.normal_directories.get(), maximum);
        assert_eq!(unknown.reserved_directories.get(), maximum);
    }

    #[test]
    fn remote_admission_reserves_and_caps_destination_ssh_tunnels_under_low_nofile() {
        // soft=128, streams=80, support=32 -> 16 descriptors left; 12 for 1 minimum work slot,
        // leaving 4 descriptors for destination-owned SSH tunnels instead of admitting all 64.
        let resources = RemoteResources::for_limits(
            std::num::NonZeroU64::new(128),
            nonzero(80),
            nonzero(80),
            nonzero(320),
            64,
        )
        .unwrap();
        assert_eq!(resources.ssh_tunnels, 4);
        assert_eq!(resources.leaf_capacity.get(), 1);
        let total = 80
            + 32
            + resources.ssh_tunnels
            + 4 * resources.leaf_capacity.get()
            + 2 * (resources.normal_directories.get() + resources.reserved_directories.get());
        assert!(
            total <= 128,
            "admitted descriptors ({total}) must fit within soft RLIMIT_NOFILE=128"
        );
        // soft=124 leaves only 12 descriptors (0 headroom for even 1 mandatory SSH tunnel)
        let err = RemoteResources::for_limits(
            std::num::NonZeroU64::new(124),
            nonzero(80),
            nonzero(80),
            nonzero(320),
            4,
        )
        .expect_err("must reject startup when not even 1 SSH tunnel + 1 work slot fits");
        assert!(
            format!("{err:#}").contains("ssh tunnel reserve=1"),
            "error should report ssh tunnel reserve: {err:#}"
        );
        // ample headroom reserves all requested tunnels before sizing leaf/directory slots
        let ample = RemoteResources::for_limits(
            std::num::NonZeroU64::new(256),
            nonzero(32),
            nonzero(32),
            nonzero(128),
            16,
        )
        .unwrap();
        assert_eq!(ample.ssh_tunnels, 16);
        let ample_total = 32
            + 32
            + ample.ssh_tunnels
            + 4 * ample.leaf_capacity.get()
            + 2 * (ample.normal_directories.get() + ample.reserved_directories.get());
        assert!(ample_total <= 256);
    }
}

#[cfg(test)]
mod unit_label_tests {
    use super::unit_label;
    use congestion::{MetadataOp, Side};

    #[test]
    fn lookup_ops_carry_side_prefix() {
        // Stat and ReadLink can be on either side, so disambiguate.
        assert_eq!(unit_label(Side::Source, MetadataOp::Stat), "src-stat");
        assert_eq!(unit_label(Side::Destination, MetadataOp::Stat), "dst-stat");
        assert_eq!(
            unit_label(Side::Source, MetadataOp::ReadLink),
            "src-read-link",
        );
        assert_eq!(
            unit_label(Side::Destination, MetadataOp::ReadLink),
            "dst-read-link",
        );
    }

    #[test]
    fn destination_only_ops_drop_prefix() {
        // Mutations + open-create only fire on the destination, so the
        // active label has no side prefix — single-FS tools like rrm
        // see "unlink", "rmdir" instead of "dst-unlink".
        assert_eq!(unit_label(Side::Destination, MetadataOp::MkDir), "mkdir");
        assert_eq!(unit_label(Side::Destination, MetadataOp::RmDir), "rmdir");
        assert_eq!(unit_label(Side::Destination, MetadataOp::Unlink), "unlink");
        assert_eq!(
            unit_label(Side::Destination, MetadataOp::HardLink),
            "hard-link",
        );
        assert_eq!(
            unit_label(Side::Destination, MetadataOp::Symlink),
            "symlink"
        );
        assert_eq!(unit_label(Side::Destination, MetadataOp::Chmod), "chmod");
        assert_eq!(
            unit_label(Side::Destination, MetadataOp::OpenCreate),
            "open-create",
        );
    }

    #[test]
    fn unused_source_side_mutation_slots_keep_src_prefix() {
        // The wiring registers a controller for every (side, op) pair,
        // including the unused (Source, mutation) slots. Those stay
        // idle and are hidden by the renderer, but if they ever fired
        // a probe (regression / wiring mistake) the label distinguishes
        // them from the active destination-side variant.
        assert_eq!(unit_label(Side::Source, MetadataOp::Unlink), "src-unlink");
        assert_eq!(unit_label(Side::Source, MetadataOp::MkDir), "src-mkdir");
    }

    #[test]
    fn labels_are_unique_across_all_resources() {
        // Sanity: 18 distinct (Side, MetadataOp) pairs must produce 18
        // distinct labels — otherwise observability::register_unit would
        // create ambiguous panel rows.
        let mut seen = std::collections::HashSet::new();
        for &side in &Side::ALL {
            for &op in &MetadataOp::ALL {
                let label = unit_label(side, op);
                assert!(seen.insert(label), "duplicate label: {label}");
            }
        }
        assert_eq!(seen.len(), congestion::N_META_RESOURCES);
    }
}

#[cfg(test)]
mod runtime_stats_tests {
    use super::*;
    use anyhow::Result;

    #[test]
    fn collect_runtime_stats_agrees_with_procfs() -> Result<()> {
        // two views of the same accounting: getrusage(2) first, then /proc, which can only be later
        let stats = collect_runtime_stats();
        let process = procfs::process::Process::myself()?;
        let stat = process.stat()?;
        let ticks = procfs::ticks_per_second();
        let cpu_tolerance_ms = 50;
        for (name, reported, ticks_used) in [
            ("user", stats.cpu_time_user_ms, stat.utime),
            ("kernel", stats.cpu_time_kernel_ms, stat.stime),
        ] {
            let expected = ticks_used * 1000 / ticks;
            assert!(
                expected.abs_diff(reported) <= cpu_tolerance_ms,
                "{name} CPU deviated by more than {cpu_tolerance_ms}ms: /proc says {expected}, got {reported}"
            );
        }
        // the kernel counts resident pages per CPU and sums them only roughly, so two readings a
        // moment apart can differ by megabytes on a busy machine with many CPUs. This checks that
        // the figure is this process's peak, in bytes; which source it prefers is pinned below.
        let expected = process.status()?.vmhwm.expect("a process has a peak RSS") * 1024;
        assert!(
            (expected / 4..=expected * 4).contains(&stats.peak_rss_bytes),
            "peak RSS is not this process's peak in bytes: /proc says {expected}, got {}",
            stats.peak_rss_bytes
        );
        Ok(())
    }

    #[test]
    fn collect_runtime_stats_counts_every_thread_including_ones_that_ended() {
        let before = collect_runtime_stats();
        // the work happens on a thread that is gone by the second reading: a sleep gives up the
        // CPU, and touching fresh memory faults its pages in
        std::thread::spawn(|| {
            std::thread::sleep(std::time::Duration::from_millis(5));
            let mut memory = vec![0u8; 16 * 1024 * 1024];
            for page in memory.chunks_mut(4096) {
                page[0] = 1;
            }
            std::hint::black_box(&memory);
        })
        .join()
        .unwrap();
        let after = collect_runtime_stats();
        assert!(
            after.voluntary_context_switches > before.voluntary_context_switches,
            "a sleep must count as a voluntary context switch: {before:?} -> {after:?}"
        );
        // at least one: with huge pages a few faults map all of it
        assert!(
            after.minor_page_faults > before.minor_page_faults,
            "touching fresh memory must count as minor page faults: {before:?} -> {after:?}"
        );
        // counters of the whole process never go backwards
        assert!(after.involuntary_context_switches >= before.involuntary_context_switches);
        assert!(after.major_page_faults >= before.major_page_faults);
    }

    #[test]
    fn cpu_time_is_whole_milliseconds_never_rounded_through_floating_point() {
        let time = |tv_sec, tv_usec| libc::timeval { tv_sec, tv_usec };
        assert_eq!(milliseconds(time(0, 0)), 0);
        assert_eq!(milliseconds(time(0, 999)), 0);
        assert_eq!(milliseconds(time(2, 10_000)), 2010);
        assert_eq!(milliseconds(time(2, 9_999)), 2009);
        assert_eq!(milliseconds(time(3600, 999_999)), 3_600_999);
    }

    #[test]
    fn peak_rss_is_the_program_s_own_and_falls_back_to_getrusage_without_procfs() {
        // safety: rusage is plain numbers, for which all zero is a valid value
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        usage.ru_maxrss = 300;
        // VmHWM is in kB, as ru_maxrss is
        assert_eq!(peak_rss_bytes(Some(200), &usage), 200 * 1024);
        assert_eq!(peak_rss_bytes(None, &usage), 300 * 1024);
    }

    #[test]
    fn runtime_stats_text_lists_cpu_memory_context_switches_and_page_faults() {
        let stats = RuntimeStats {
            cpu_time_user_ms: 1500,
            cpu_time_kernel_ms: 250,
            peak_rss_bytes: 20 * 1024 * 1024,
            voluntary_context_switches: 1234,
            involuntary_context_switches: 56,
            minor_page_faults: 7890,
            major_page_faults: 2,
        };
        assert_eq!(
            runtime_stats_text("  source ", &stats),
            "  source cpu time : 1.75s | k: 250.00ms | u: 1.50s\n\
             \x20 source peak RSS : 20.0 MiB (20971520 bytes)\n\
             \x20 source context switches : 1234 voluntary | 56 involuntary\n\
             \x20 source page faults : 7890 minor | 2 major"
        );
        // a process on its own has no role to name
        assert!(
            runtime_stats_text("", &stats)
                .starts_with("cpu time : 1.75s | k: 250.00ms | u: 1.50s\n")
        );
    }
}

#[cfg(test)]
mod summary_json_tests {
    use super::*;

    fn stats(first: u64) -> RuntimeStats {
        RuntimeStats {
            cpu_time_user_ms: first,
            cpu_time_kernel_ms: first + 1,
            peak_rss_bytes: first + 2,
            voluntary_context_switches: first + 3,
            involuntary_context_switches: first + 4,
            minor_page_faults: first + 5,
            major_page_faults: first + 6,
        }
    }

    #[test]
    fn summary_json_is_one_flat_object_of_counters_walltime_and_process_stats() {
        let summary = crate::copy::Summary {
            bytes_copied: 4096,
            files_copied: 3,
            directories_created: 1,
            ..Default::default()
        };
        let walltime = std::time::Duration::from_millis(1500);
        let value = summary_json(&summary, walltime, &stats(10), None);
        let object = value.as_object().expect("the summary is a JSON object");
        assert_eq!(object["bytes_copied"], 4096);
        assert_eq!(object["files_copied"], 3);
        assert_eq!(object["directories_created"], 1);
        assert_eq!(object["rm_summary"]["files_removed"], 0);
        assert_eq!(object["walltime_ms"], 1500);
        for (key, expected) in [
            ("cpu_time_user_ms", 10),
            ("cpu_time_kernel_ms", 11),
            ("peak_rss_bytes", 12),
            ("voluntary_context_switches", 13),
            ("involuntary_context_switches", 14),
            ("minor_page_faults", 15),
            ("major_page_faults", 16),
        ] {
            assert_eq!(object[key], expected, "{key}");
        }
        // only a remote copy has other processes to report
        assert!(!object.contains_key("remote"));
        // exact numbers throughout: nothing is rounded for reading
        assert!(
            object
                .values()
                .all(|field| field.is_u64() || field.is_object())
        );
    }

    #[test]
    fn summary_json_reports_each_daemon_of_a_remote_copy_under_its_role() {
        let remote = crate::RemoteRuntimeStats {
            source_host: "alpha".to_string(),
            source_stats: stats(100),
            dest_host: "beta".to_string(),
            dest_stats: stats(200),
        };
        let value = summary_json(
            &crate::copy::Summary::default(),
            std::time::Duration::ZERO,
            &stats(10),
            Some(&remote),
        );
        // the top level is the process that prints the summary: the master
        assert_eq!(value["cpu_time_user_ms"], 10);
        assert_eq!(value["remote"]["source"]["host"], "alpha");
        assert_eq!(value["remote"]["source"]["cpu_time_user_ms"], 100);
        assert_eq!(value["remote"]["source"]["peak_rss_bytes"], 102);
        assert_eq!(value["remote"]["destination"]["host"], "beta");
        assert_eq!(value["remote"]["destination"]["minor_page_faults"], 205);
        assert_eq!(value["remote"].as_object().unwrap().len(), 2);
    }
}

#[cfg(test)]
mod resolve_log_path_tests {
    use super::*;

    #[test]
    fn full_path_with_extension() {
        let p = std::path::Path::new("/tmp/foo.hdr");
        assert_eq!(
            resolve_log_path(p, "rcp"),
            std::path::PathBuf::from("/tmp/foo.rcp.hdr"),
        );
    }

    #[test]
    fn bare_filename_resolves_to_current_dir() {
        let p = std::path::Path::new("foo.hdr");
        assert_eq!(
            resolve_log_path(p, "rcp"),
            std::path::PathBuf::from("./foo.rcp.hdr"),
        );
    }

    #[test]
    fn no_extension_defaults_to_hdr() {
        let p = std::path::Path::new("/tmp/foo");
        assert_eq!(
            resolve_log_path(p, "rcp"),
            std::path::PathBuf::from("/tmp/foo.rcp.hdr"),
        );
    }

    #[test]
    #[cfg(unix)]
    fn preserves_non_utf8_stem() {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        // Build a path with an invalid-UTF-8 stem: /tmp/<0xFF><0xFE>.hdr
        let mut raw_name = vec![b'/', b't', b'm', b'p', b'/'];
        raw_name.extend_from_slice(&[0xFF, 0xFE]);
        raw_name.extend_from_slice(b".hdr");
        let p = std::path::PathBuf::from(std::ffi::OsString::from_vec(raw_name));
        let resolved = resolve_log_path(&p, "rcp");
        // The non-UTF-8 stem must be preserved; the suffix and extension
        // append cleanly.
        let bytes = resolved.as_os_str().as_bytes();
        assert!(
            bytes.windows(2).any(|w| w == [0xFF, 0xFE]),
            "non-UTF-8 bytes must survive resolution; got bytes: {bytes:?}",
        );
        assert!(
            bytes.ends_with(b".rcp.hdr"),
            "expected .rcp.hdr suffix; got bytes: {bytes:?}",
        );
    }
}

#[cfg(test)]
mod validate_histogram_log_target_tests {
    use super::*;

    fn throttle_with_log_path(path: Option<std::path::PathBuf>) -> ThrottleConfig {
        ThrottleConfig {
            histogram_enabled: path.is_some(),
            histogram_log_path: path,
            ..Default::default()
        }
    }

    #[test]
    fn no_log_path_is_ok() {
        let throttle = throttle_with_log_path(None);
        assert!(validate_histogram_log_target(&throttle, "rcp").is_ok());
    }

    #[test]
    fn writable_resolved_path_is_ok() {
        let dir = tempfile::tempdir().unwrap();
        let throttle = throttle_with_log_path(Some(dir.path().join("foo.hdr")));
        assert!(validate_histogram_log_target(&throttle, "rcp").is_ok());
    }

    #[test]
    fn resolved_path_existing_as_directory_is_rejected() {
        // Create a directory at the exact resolved path; OpenOptions::open
        // with create+truncate fails when target is a directory.
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("foo.rcp.hdr");
        std::fs::create_dir(&blocker).unwrap();
        let throttle = throttle_with_log_path(Some(dir.path().join("foo.hdr")));
        let err = validate_histogram_log_target(&throttle, "rcp").unwrap_err();
        assert!(
            err.contains("histogram-log") && err.contains("foo.rcp.hdr"),
            "got: {err}",
        );
    }

    #[test]
    fn resolved_path_in_missing_parent_is_rejected() {
        let throttle = throttle_with_log_path(Some("/nonexistent-dir-67890/foo.hdr".into()));
        let err = validate_histogram_log_target(&throttle, "rcp").unwrap_err();
        assert!(err.contains("histogram-log"), "got: {err}");
    }

    #[test]
    fn log_path_pointing_at_existing_directory_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let throttle = throttle_with_log_path(Some(dir.path().to_path_buf()));
        let err = validate_histogram_log_target(&throttle, "rcp").unwrap_err();
        assert!(err.contains("directory"), "got: {err}");
    }

    #[test]
    fn log_path_with_no_filename_is_rejected() {
        // PathBuf::from("/") has parent() == None and file_name() == None.
        let throttle = throttle_with_log_path(Some(std::path::PathBuf::from("/")));
        let err = validate_histogram_log_target(&throttle, "rcp").unwrap_err();
        assert!(
            err.contains("filename") || err.contains("directory"),
            "got: {err}",
        );
    }

    #[test]
    #[cfg(unix)]
    fn resolved_path_existing_as_symlink_is_rejected() {
        // Defense against symlink-based hijacking: a local attacker who
        // can pre-create the predictable suffixed path as a symlink must
        // not be able to redirect the truncating open to a victim file.
        let dir = tempfile::tempdir().unwrap();
        // The resolved path will be `<dir>/foo.rcp.hdr`. Pre-create it as
        // a symlink pointing somewhere else (in this test, just to a
        // sibling file we don't care about).
        let target = dir.path().join("victim.txt");
        std::fs::write(&target, b"do not clobber").unwrap();
        let resolved_path = dir.path().join("foo.rcp.hdr");
        std::os::unix::fs::symlink(&target, &resolved_path).unwrap();
        let throttle = throttle_with_log_path(Some(dir.path().join("foo.hdr")));
        let err = validate_histogram_log_target(&throttle, "rcp").unwrap_err();
        assert!(
            err.contains("symlink") || err.contains("ELOOP") || err.contains("Too many levels"),
            "got: {err}",
        );
        // Victim file content is preserved (the truncating open never reached it).
        let preserved = std::fs::read(&target).unwrap();
        assert_eq!(preserved, b"do not clobber");
    }
}

#[cfg(test)]
mod timing_output_tests {
    #[test]
    fn trace_artifact_names_are_portable_for_ci_uploads() {
        for extension in ["json", "scopes.json", "timings.json", "folded"] {
            let path = super::generate_trace_filename("/tmp/trace", "rcp-master", extension);
            let filename = std::path::Path::new(&path)
                .file_name()
                .unwrap()
                .to_str()
                .unwrap();
            assert!(
                !filename.contains([':', '"', '<', '>', '|', '*', '?', '\\', '\r', '\n']),
                "artifact upload rejects non-portable filename: {filename}"
            );
        }
    }

    #[test]
    fn shared_prefix_keeps_summary_and_both_chrome_artifacts_intact() {
        const CHILD: &str = "RCP_TEST_SHARED_TIMING_PREFIX";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime_setup::timing_output_tests::shared_prefix_keeps_summary_and_both_chrome_artifacts_intact",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let directory = tempfile::tempdir().unwrap();
        let prefix = directory.path().join("shared").to_str().unwrap().to_owned();
        let guards = super::install_tracing_subscriber(
            false,
            0,
            crate::TracingConfig {
                timings_prefix: Some(prefix.clone()),
                chrome_trace_prefix: Some(prefix),
                trace_identifier: "collision-test".to_owned(),
                ..crate::TracingConfig::default()
            },
        )
        .unwrap();
        crate::timing_scope!("completed").finish();
        let span = tracing::info_span!("ordinary-poll-span");
        span.in_scope(|| {});
        drop(span);
        guards.finish().unwrap();
        drop(guards);
        let paths: Vec<_> = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(
            paths.len(),
            3,
            "summary, poll trace, and elapsed trace must be independent files"
        );
        let summary = paths
            .iter()
            .find(|path| path.to_str().unwrap().ends_with(".timings.json"))
            .expect("summary suffix");
        let timeline = paths
            .iter()
            .find(|path| path.to_str().unwrap().ends_with(".scopes.json"))
            .expect("elapsed timeline suffix");
        let poll = paths
            .iter()
            .find(|path| *path != summary && *path != timeline)
            .unwrap();
        let summary: serde_json::Value =
            serde_json::from_reader(std::fs::File::open(summary).unwrap()).unwrap();
        assert_eq!(summary["scopes"][0]["name"], "completed");
        let timeline: serde_json::Value =
            serde_json::from_reader(std::fs::File::open(timeline).unwrap()).unwrap();
        assert_eq!(timeline[0]["name"], "completed");
        let poll: serde_json::Value =
            serde_json::from_reader(std::fs::File::open(poll).unwrap()).unwrap();
        assert!(poll.is_array() || poll["traceEvents"].is_array());
    }

    #[test]
    fn build_verbose_env_filter_allows_dry_run_target_at_default_verbosity() {
        let filter = super::build_verbose_env_filter(0);
        let rendered = filter.to_string();
        assert!(
            rendered.contains("dry_run=info"),
            "default verbosity filter must allow dry_run target at INFO: {rendered}"
        );
    }
}
