//! Low-overhead `dial9` runtime telemetry integration used by [`crate::run`].
//!
//! When `--dial9-trace=<PREFIX>` is absent, none of the recording machinery in
//! this module is instantiated: [`crate::run`] builds a plain Tokio runtime and
//! pays zero runtime hook overhead.
//!
//! When `--dial9-trace=<PREFIX>` is present, [`Dial9RuntimeSession`] owns the
//! process-wide [`dial9::Recorder`], configures the rotating
//! [`dial9::DiskBuffer`] inside a per-process directory
//! (`<prefix>-<identifier>-<hostname>-<pid>-<timestamp>`), registers the
//! requested telemetry scopes (`tokio`, `cpu`, `sched`, `process`, `tracing`),
//! attaches the Tokio runtime via [`Dial9RuntimeSession::attach_runtime`], and
//! drives graceful shutdown after the Tokio runtime shuts down so worker
//! thread-local buffers drain before the final segment is sealed, symbolized,
//! and compressed.
//!
//! # Lifecycle ordering
//!
//! 1. [`Dial9Config::validate`] runs before the tracing subscriber or runtime
//!    is initialized so invalid options fail fast at startup.
//! 2. When [`Dial9Scopes::tracing`] is enabled,
//!    [`dial9_utils::tracing_layer::Dial9TracingLayer`] is installed in the
//!    `tracing_subscriber` registry; it checks `Dial9Handle::current()` lazily
//!    so it stays inert until [`Dial9RuntimeSession::start`] publishes the
//!    recorder handle.
//! 3. [`Dial9RuntimeSession::start`] runs after `RLIMIT_NOFILE` is raised and
//!    file admission is validated, and before Tokio workers spawn, so
//!    `perf_event_open` descriptors inherit onto every runtime thread while
//!    refused startups leave no trace directory or signal handlers behind.
//! 4. After `runtime.shutdown_timeout(...)` completes, [`Dial9RuntimeSession::shutdown`]
//!    unregisters the calling thread from any active `ctimer` fallback and calls
//!    `Recorder::graceful_shutdown` with [`DIAL9_SHUTDOWN_TIMEOUT`] to flush,
//!    symbolize, and write back the final trace segment and release `dial9`'s
//!    process-wide recorder slot.

use anyhow::Context;
use dial9::{Dial9HandleTokioExt, RecorderPerfExt, RecorderPipelineExt};
use serde::{Deserialize, Serialize};

/// Default total on-disk retention budget per process (100 MiB).
pub(crate) const DEFAULT_DIAL9_MAX_SIZE: u64 = 100 * 1024 * 1024;
/// Upper cap for automatically derived per-segment rotation size (20 MiB).
pub(crate) const DEFAULT_DIAL9_SEGMENT_SIZE_CAP: u64 = 20 * 1024 * 1024;
/// Default CPU profiling sampling frequency in Hz.
pub(crate) const DEFAULT_DIAL9_CPU_FREQUENCY_HZ: u64 = 99;
/// Minimum allowed CPU profiling sampling frequency in Hz.
pub(crate) const MIN_DIAL9_CPU_FREQUENCY_HZ: u64 = 1;
/// Maximum allowed CPU profiling sampling frequency in Hz.
pub(crate) const MAX_DIAL9_CPU_FREQUENCY_HZ: u64 = 10_000;
/// Bounded wait for background symbolization and compression during shutdown.
///
/// Exported so the remote master's `rcpd` exit-wait timeout accounts for daemon
/// trace finalization when `--dial9-trace` is active.
pub const DIAL9_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Process-wide guard preventing a second concurrent session from mutating
/// global `ctimer` state or creating orphan trace directories before `dial9`
/// rejects the duplicate recorder.
static SESSION_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

struct SessionSlotGuard;

impl SessionSlotGuard {
    fn try_claim() -> anyhow::Result<Self> {
        if SESSION_ACTIVE
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            anyhow::bail!("a dial9 recording session is already active in this process");
        }
        Ok(Self)
    }
}

impl Drop for SessionSlotGuard {
    fn drop(&mut self) {
        SESSION_ACTIVE.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Individual telemetry sources selectable via `--dial9-trace-scope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, clap::ValueEnum, Serialize, Deserialize)]
pub enum Dial9Scope {
    /// Tokio scheduler telemetry (polls, parks/unparks, task lifecycle, schedule latency).
    #[value(name = "tokio")]
    Tokio,
    /// Process-wide CPU stack sampling (`perf_event_open` with `ctimer` fallback).
    #[value(name = "cpu")]
    Cpu,
    /// Per-worker Linux context-switch stack sampling (requires `tokio` scope).
    #[value(name = "sched")]
    Sched,
    /// Periodic process resource-usage snapshots (`getrusage`).
    #[value(name = "process")]
    Process,
    /// Bridge `rcp` `tracing` spans onto the `dial9` timeline.
    #[value(name = "tracing")]
    Tracing,
    /// Enable all telemetry scopes (`tokio`, `cpu`, `sched`, `process`, `tracing`).
    #[value(name = "all")]
    All,
}

impl std::fmt::Display for Dial9Scope {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Tokio => "tokio",
            Self::Cpu => "cpu",
            Self::Sched => "sched",
            Self::Process => "process",
            Self::Tracing => "tracing",
            Self::All => "all",
        };
        formatter.write_str(name)
    }
}

/// Resolved set of `dial9` telemetry scopes to record.
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat telemetry scope flags matching --dial9-trace-scope CLI options"
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dial9Scopes {
    /// Record Tokio runtime polls, parks, task spawns/terminations, and schedule latency.
    pub tokio: bool,
    /// Record periodic CPU stack samples (`perf_event_open` with `ctimer` fallback).
    pub cpu: bool,
    /// Record Tokio worker context-switch stack samples (`perf_event_open`).
    pub sched: bool,
    /// Record periodic `getrusage(RUSAGE_SELF)` process resource snapshots.
    pub process: bool,
    /// Record `rcp` `tracing` spans via `Dial9TracingLayer`.
    pub tracing: bool,
}

impl Default for Dial9Scopes {
    fn default() -> Self {
        Self {
            tokio: true,
            cpu: true,
            sched: false,
            process: false,
            tracing: false,
        }
    }
}

impl Dial9Scopes {
    /// Build a resolved scope set from parsed CLI scope items.
    #[must_use]
    pub(crate) fn from_items(items: &[Dial9Scope]) -> Self {
        let mut scopes = Self {
            tokio: false,
            cpu: false,
            sched: false,
            process: false,
            tracing: false,
        };
        for item in items {
            match item {
                Dial9Scope::Tokio => scopes.tokio = true,
                Dial9Scope::Cpu => scopes.cpu = true,
                Dial9Scope::Sched => scopes.sched = true,
                Dial9Scope::Process => scopes.process = true,
                Dial9Scope::Tracing => scopes.tracing = true,
                Dial9Scope::All => {
                    scopes.tokio = true;
                    scopes.cpu = true;
                    scopes.sched = true;
                    scopes.process = true;
                    scopes.tracing = true;
                }
            }
        }
        scopes
    }

    /// Return `true` when no scope is enabled.
    #[must_use]
    pub(crate) const fn is_empty(self) -> bool {
        !(self.tokio || self.cpu || self.sched || self.process || self.tracing)
    }
}

impl std::fmt::Display for Dial9Scopes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        let entries = [
            (self.tokio, "tokio"),
            (self.cpu, "cpu"),
            (self.sched, "sched"),
            (self.process, "process"),
            (self.tracing, "tracing"),
        ];
        for (enabled, name) in entries {
            if enabled {
                if !first {
                    formatter.write_str(",")?;
                }
                formatter.write_str(name)?;
                first = false;
            }
        }
        Ok(())
    }
}

/// Configuration for `dial9` flight-recorder telemetry.
///
/// Present on [`crate::TracingConfig`] only when `--dial9-trace` is set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dial9Config {
    /// Output path prefix expanded per process into a trace segment directory.
    pub prefix: String,
    /// Enabled telemetry scopes.
    pub scopes: Dial9Scopes,
    /// Maximum total bytes retained across rotated trace segments on disk.
    pub max_total_size: u64,
    /// Optional maximum size per rotated segment. When `None`, defaults to
    /// `min(20 MiB, max_total_size / 4)` with a minimum of 1 byte.
    pub segment_size: Option<u64>,
    /// CPU sampling frequency in Hz when [`Dial9Scopes::cpu`] is enabled.
    pub cpu_frequency_hz: u64,
}

impl Dial9Config {
    /// Create a configuration with default scopes (`tokio,cpu`), disk budget
    /// (100 MiB), automatic segment sizing, and 99 Hz CPU sampling.
    #[must_use]
    pub fn with_defaults(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            scopes: Dial9Scopes::default(),
            max_total_size: DEFAULT_DIAL9_MAX_SIZE,
            segment_size: None,
            cpu_frequency_hz: DEFAULT_DIAL9_CPU_FREQUENCY_HZ,
        }
    }

    /// Resolve the per-segment rotation threshold in bytes.
    #[must_use]
    pub(crate) fn effective_segment_size(&self) -> u64 {
        self.segment_size
            .unwrap_or_else(|| (self.max_total_size / 4).clamp(1, DEFAULT_DIAL9_SEGMENT_SIZE_CAP))
    }

    /// Validate all `dial9` configuration invariants before startup.
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.prefix.is_empty() {
            return Err("--dial9-trace prefix must not be empty".to_string());
        }
        if self.scopes.is_empty() {
            return Err("--dial9-trace-scope must select at least one scope".to_string());
        }
        if self.scopes.sched && !self.scopes.tokio {
            return Err(
                "--dial9-trace-scope 'sched' requires 'tokio' scope (context-switch profiling attaches to Tokio worker threads)"
                    .to_string(),
            );
        }
        if self.max_total_size == 0 {
            return Err("--dial9-max-size must be greater than 0".to_string());
        }
        if let Some(segment_size) = self.segment_size {
            if segment_size == 0 {
                return Err("--dial9-segment-size must be greater than 0".to_string());
            }
            if segment_size > self.max_total_size {
                return Err(format!(
                    "--dial9-segment-size ({}) must not exceed --dial9-max-size ({})",
                    bytesize::ByteSize(segment_size),
                    bytesize::ByteSize(self.max_total_size),
                ));
            }
        }
        if !(MIN_DIAL9_CPU_FREQUENCY_HZ..=MAX_DIAL9_CPU_FREQUENCY_HZ)
            .contains(&self.cpu_frequency_hz)
        {
            return Err(format!(
                "--dial9-cpu-frequency must be between {MIN_DIAL9_CPU_FREQUENCY_HZ} and {MAX_DIAL9_CPU_FREQUENCY_HZ} Hz"
            ));
        }
        Ok(())
    }
}

/// Generate the per-process trace directory path from a user-supplied prefix
/// and tool/role identifier (`rcp-master`, `rcpd-source`, `rcpd-destination`,
/// `rcmp`, etc.).
#[must_use]
pub(crate) fn generate_dial9_trace_dir(prefix: &str, identifier: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(crate::runtime_setup::generate_trace_base(
        prefix, identifier,
    ))
}

/// Active `dial9` recording session owned by [`crate::runtime_setup::BuiltRuntime`].
///
/// Must outlive the attached Tokio runtime; call [`Self::shutdown`] (or drop
/// after the runtime drops) so worker thread-local buffers drain before the
/// final segment is sealed and symbolized.
pub(crate) struct Dial9RuntimeSession {
    recorder: Option<dial9::Recorder>,
    scopes: Dial9Scopes,
    cpu_started: bool,
    // declared last so the process slot stays claimed until recorder shutdown completes
    _slot: SessionSlotGuard,
}

impl Dial9RuntimeSession {
    fn build_disk_buffer(
        trace_dir: &std::path::Path,
        config: &Dial9Config,
        trace_identifier: &str,
    ) -> anyhow::Result<dial9::DiskBuffer> {
        let segment_size = config.effective_segment_size();
        dial9::DiskBuffer::builder()
            .base_path(trace_dir)
            .max_file_size(segment_size)
            .max_total_size(config.max_total_size)
            .segment_metadata(vec![
                ("rcp.identifier".to_string(), trace_identifier.to_string()),
                (
                    "rcp.version".to_string(),
                    env!("CARGO_PKG_VERSION").to_string(),
                ),
            ])
            .build()
            .with_context(|| {
                format!(
                    "failed to initialize dial9 trace directory '{}'",
                    trace_dir.display()
                )
            })
    }

    fn emit_startup_notices(
        trace_dir: &std::path::Path,
        scopes: Dial9Scopes,
        cpu_backend: Option<&'static str>,
        startup_warnings: Vec<String>,
    ) {
        match cpu_backend {
            Some(backend) => {
                tracing::warn!(
                    target: crate::runtime_setup::NOTICE_TARGET,
                    "Dial9 trace will be written to: {} (scopes: {}, cpu backend: {})",
                    trace_dir.display(),
                    scopes,
                    backend,
                );
            }
            None => {
                tracing::warn!(
                    target: crate::runtime_setup::NOTICE_TARGET,
                    "Dial9 trace will be written to: {} (scopes: {})",
                    trace_dir.display(),
                    scopes,
                );
            }
        }
        for warning in startup_warnings {
            tracing::warn!(target: crate::runtime_setup::NOTICE_TARGET, "{warning}");
        }
    }

    /// Initialize the rotating [`dial9::DiskBuffer`], start requested sources,
    /// install the process-global handle, and emit a startup notice.
    pub(crate) fn start(config: &Dial9Config, trace_identifier: &str) -> anyhow::Result<Self> {
        let slot = SessionSlotGuard::try_claim()?;
        let trace_dir = generate_dial9_trace_dir(&config.prefix, trace_identifier);
        let writer = Self::build_disk_buffer(&trace_dir, config, trace_identifier)?;
        let mut builder = dial9::recorder(writer);
        let mut cpu_backend: Option<&'static str> = None;
        let mut sched_started = false;
        let mut startup_warnings: Vec<String> = Vec::new();
        if config.scopes.cpu {
            let cpu_config =
                dial9::cpu::CpuProfilingConfig::default().frequency_hz(config.cpu_frequency_hz);
            match dial9::cpu::CpuProfiler::start(cpu_config) {
                Ok(profiler) => {
                    cpu_backend = Some(profiler.active_backend().as_str());
                    builder = builder.source(profiler).on_recording_thread_start(|| {
                        let _ = dial9_perf_self_profile::register_current_thread();
                        dial9_perf_self_profile::unregister_current_thread
                    });
                }
                Err(error) => {
                    let only_cpu = !(config.scopes.tokio
                        || config.scopes.sched
                        || config.scopes.process
                        || config.scopes.tracing);
                    if only_cpu {
                        return Err(error)
                            .context("failed to start dial9 CPU profiler (only requested scope)");
                    }
                    startup_warnings.push(format!(
                        "Dial9 CPU profiling failed to start ({error:#}); continuing without CPU samples"
                    ));
                    builder = builder.segment_metadata([(
                        "cpu.profile.status".to_string(),
                        format!("failed: {error}"),
                    )]);
                }
            }
        }
        if config.scopes.sched {
            match dial9::cpu::SchedProfiler::new(dial9::cpu::SchedEventConfig::default()) {
                Ok(profiler) => {
                    sched_started = true;
                    builder = builder.source(profiler);
                }
                Err(error) => {
                    startup_warnings.push(format!(
                        "Dial9 scheduler context-switch profiling failed to start ({error:#}); continuing without sched events"
                    ));
                    builder = builder.segment_metadata([(
                        "sched.profile.status".to_string(),
                        format!("failed: {error}"),
                    )]);
                }
            }
        }
        // SchedProfiler does not register SymbolizeProcessor in dial9's default pipeline; attach
        // offline symbolization + gzip explicitly when sched is active without CpuProfiler
        if sched_started && cpu_backend.is_none() {
            builder =
                builder.with_custom_pipeline(|pipeline| pipeline.symbolize().gzip().write_back());
        }
        if config.scopes.process {
            builder = builder
                .with_process_resource_usage(dial9::process::ProcessResourceUsageConfig::default());
        }
        let cpu_started = cpu_backend.is_some();
        let recorder = builder.build();
        if !recorder.handle().is_connected() {
            if cpu_started {
                dial9_perf_self_profile::unregister_current_thread();
            }
            anyhow::bail!(
                "dial9 recorder failed to claim process slot (another recorder is active)"
            );
        }
        if let Err(error) = recorder.install_global_handle() {
            tracing::debug!("dial9 global handle already installed: {error:#}");
        }
        Self::emit_startup_notices(&trace_dir, config.scopes, cpu_backend, startup_warnings);
        Ok(Self {
            recorder: Some(recorder),
            scopes: config.scopes,
            cpu_started,
            _slot: slot,
        })
    }

    /// Attach `builder` to this session's recorder and construct the Tokio runtime.
    pub(crate) fn attach_runtime(
        &self,
        builder: tokio::runtime::Builder,
        trace_identifier: &str,
    ) -> anyhow::Result<tokio::runtime::Runtime> {
        let recorder = self
            .recorder
            .as_ref()
            .expect("dial9 recorder is live until shutdown");
        let mut hooks = dial9::TokioHooks::default();
        // when tokio instrumentation is disabled, dial9 skips its own thread hooks; register
        // runtime threads explicitly so the ctimer CPU fallback still samples workers and the
        // blocking pool (no-op when perf_event_open is active)
        if !self.scopes.tokio && self.cpu_started {
            hooks.on_thread_start(|| {
                let _ = dial9_perf_self_profile::register_current_thread();
            });
            hooks.on_thread_stop(dial9_perf_self_profile::unregister_current_thread);
        }
        let options = dial9::TokioAttachOptions::builder()
            .runtime_name(trace_identifier)
            .tokio_instrumentation_enabled(self.scopes.tokio)
            .task_tracking_enabled(self.scopes.tokio)
            .tokio_hooks(hooks)
            .build();
        recorder
            .handle()
            .attach_tokio_runtime(builder, options)
            .context("failed to create dial9-instrumented Tokio runtime")
    }

    /// Drive `future` on `runtime`, routing through [`dial9::block_on`] when
    /// Tokio scheduler instrumentation is active so the root future is tracked
    /// as a Tokio task rather than running outside task poll hooks.
    pub(crate) fn block_on<F>(&self, runtime: &tokio::runtime::Runtime, future: F) -> F::Output
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if self.scopes.tokio {
            dial9::block_on(runtime, future)
        } else {
            runtime.block_on(future)
        }
    }

    /// Flush remaining events, seal the final segment, and wait up to
    /// [`DIAL9_SHUTDOWN_TIMEOUT`] for background symbolization and compression.
    pub(crate) fn shutdown(mut self) {
        self.teardown();
    }

    fn teardown(&mut self) {
        let Some(recorder) = self.recorder.take() else {
            return;
        };
        // unregister the calling thread's ctimer POSIX timer BEFORE graceful_shutdown drops
        // CtimerSampler (which clears CTIMER_ACTIVE and would turn unregister into a no-op,
        // leaking the thread timer and breaking subsequent ctimer runs in the same process)
        if self.cpu_started {
            dial9_perf_self_profile::unregister_current_thread();
            self.cpu_started = false;
        }
        recorder.graceful_shutdown(DIAL9_SHUTDOWN_TIMEOUT);
    }
}

impl Drop for Dial9RuntimeSession {
    fn drop(&mut self) {
        self.teardown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_scopes_are_tokio_and_cpu() {
        let scopes = Dial9Scopes::default();
        assert!(scopes.tokio);
        assert!(scopes.cpu);
        assert!(!scopes.sched);
        assert!(!scopes.process);
        assert!(!scopes.tracing);
        assert_eq!(scopes.to_string(), "tokio,cpu");
    }

    #[test]
    fn from_items_expands_all_and_deduplicates() {
        let scopes = Dial9Scopes::from_items(&[Dial9Scope::All]);
        assert!(scopes.tokio && scopes.cpu && scopes.sched && scopes.process && scopes.tracing);
        assert_eq!(scopes.to_string(), "tokio,cpu,sched,process,tracing");
        let dup = Dial9Scopes::from_items(&[Dial9Scope::Cpu, Dial9Scope::Tokio, Dial9Scope::Cpu]);
        assert_eq!(dup, Dial9Scopes::default());
    }

    #[test]
    fn effective_segment_size_adapts_to_small_max_size() {
        let mut cfg = Dial9Config::with_defaults("/tmp/d9");
        assert_eq!(cfg.effective_segment_size(), DEFAULT_DIAL9_SEGMENT_SIZE_CAP);
        cfg.max_total_size = 16 * 1024 * 1024;
        assert_eq!(cfg.effective_segment_size(), 4 * 1024 * 1024);
        cfg.max_total_size = 2;
        assert_eq!(cfg.effective_segment_size(), 1);
        cfg.segment_size = Some(2);
        assert_eq!(cfg.effective_segment_size(), 2);
    }

    #[test]
    fn validate_rejects_invalid_configurations() {
        let mut empty_prefix = Dial9Config::with_defaults("");
        assert!(empty_prefix.validate().is_err());
        empty_prefix.prefix = "/tmp/d9".to_string();
        assert!(empty_prefix.validate().is_ok());
        let mut empty_scopes = Dial9Config::with_defaults("/tmp/d9");
        empty_scopes.scopes = Dial9Scopes::from_items(&[]);
        assert!(empty_scopes.validate().is_err());
        let mut sched_without_tokio = Dial9Config::with_defaults("/tmp/d9");
        sched_without_tokio.scopes = Dial9Scopes::from_items(&[Dial9Scope::Sched]);
        assert!(
            sched_without_tokio
                .validate()
                .unwrap_err()
                .contains("requires 'tokio'")
        );
        let mut zero_max = Dial9Config::with_defaults("/tmp/d9");
        zero_max.max_total_size = 0;
        assert!(zero_max.validate().is_err());
        let mut zero_seg = Dial9Config::with_defaults("/tmp/d9");
        zero_seg.segment_size = Some(0);
        assert!(zero_seg.validate().is_err());
        let mut seg_gt_max = Dial9Config::with_defaults("/tmp/d9");
        seg_gt_max.max_total_size = 10 * 1024 * 1024;
        seg_gt_max.segment_size = Some(12 * 1024 * 1024);
        assert!(seg_gt_max.validate().is_err());
        let mut bad_freq_low = Dial9Config::with_defaults("/tmp/d9");
        bad_freq_low.cpu_frequency_hz = 0;
        assert!(bad_freq_low.validate().is_err());
        let mut bad_freq_high = Dial9Config::with_defaults("/tmp/d9");
        bad_freq_high.cpu_frequency_hz = MAX_DIAL9_CPU_FREQUENCY_HZ + 1;
        assert!(bad_freq_high.validate().is_err());
    }
}
