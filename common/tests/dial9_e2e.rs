//! End-to-end runtime verification of `common::run` with `dial9` telemetry.
//!
//! Exercises Tokio scheduler capture, CPU sampling and symbolization on the
//! host binary (both default backend and forced `ctimer` fallback), `tracing`
//! span bridging under normal and `--quiet` modes, `process` resource capture,
//! and repeated sequential `common::run` invocations in one process (including
//! repeated `ctimer` runs).

use dial9::analysis::TraceReader;
use dial9::analysis::analysis_events::{CpuSampleSource, Dial9Event};

const CHILD_MODE_ENV: &str = "RCP_DIAL9_E2E_CHILD";

fn find_trace_segments(parent: &std::path::Path, prefix_name: &str) -> Vec<std::path::PathBuf> {
    let dirs: Vec<_> = std::fs::read_dir(parent)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(prefix_name))
        })
        .collect();
    assert_eq!(
        dirs.len(),
        1,
        "expected exactly one dial9 trace directory matching '{prefix_name}' in {parent:?}, found {dirs:?}"
    );
    let mut segments: Vec<_> = std::fs::read_dir(&dirs[0])
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        std::path::Path::new(name)
                            .extension()
                            .is_some_and(|ext| ext.eq_ignore_ascii_case("bin"))
                            || name.ends_with(".bin.gz")
                    })
        })
        .collect();
    segments.sort();
    assert!(
        !segments.is_empty(),
        "expected at least one sealed dial9 segment in {:?}",
        dirs[0]
    );
    segments
}

fn read_all_segments(segments: &[std::path::PathBuf]) -> Vec<TraceReader> {
    segments
        .iter()
        .map(|path| {
            TraceReader::new(path.to_str().unwrap())
                .unwrap_or_else(|err| panic!("failed to decode {}: {err}", path.display()))
        })
        .collect()
}

fn thread_cpu_time_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // safety: `ts` is a valid writable `timespec` and `CLOCK_THREAD_CPUTIME_ID` is a standard Linux clock
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut ts) };
    assert_eq!(rc, 0, "clock_gettime(CLOCK_THREAD_CPUTIME_ID) failed");
    u64::try_from(ts.tv_sec)
        .expect("monotonic thread CPU seconds are non-negative")
        .saturating_mul(1_000_000_000)
        .saturating_add(
            u64::try_from(ts.tv_nsec).expect("monotonic thread CPU nanoseconds are non-negative"),
        )
}

#[inline(never)]
fn burn_thread_cpu_ms(ms: u64) -> u64 {
    let start = thread_cpu_time_ns();
    let target_ns = ms.saturating_mul(1_000_000);
    let mut acc = 1u64;
    while thread_cpu_time_ns().saturating_sub(start) < target_ns {
        for i in 0..10_000u64 {
            acc = acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(i);
        }
        std::hint::black_box(acc);
    }
    acc
}

fn run_isolated_child(test_name: &str, extra_env: &[(&str, &str)]) {
    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", test_name, "--nocapture"])
        .env(CHILD_MODE_ENV, "1");
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    let output = cmd.output().expect("spawn isolated child test");
    assert!(
        output.status.success(),
        "child test {test_name} failed (status {:?}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end dial9 subprocess test covering setup, workload execution, and trace assertions"
)]
fn records_tokio_cpu_process_and_tracing_events_and_symbolizes() {
    if std::env::var_os(CHILD_MODE_ENV).is_none() {
        run_isolated_child(
            "records_tokio_cpu_process_and_tracing_events_and_symbolizes",
            &[],
        );
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().join("full");
    let mut dial9 = common::Dial9Config::with_defaults(prefix.to_str().unwrap());
    dial9.scopes = common::Dial9Scopes {
        tokio: true,
        cpu: true,
        sched: false,
        process: true,
        tracing: true,
    };
    dial9.cpu_frequency_hz = 199;
    let summary = common::run::<_, String, anyhow::Error>(
        None,
        common::OutputConfig::default(),
        common::RuntimeConfig {
            max_workers: 2,
            max_blocking_threads: 4,
        },
        common::ThrottleConfig::default(),
        common::TracingConfig {
            trace_identifier: "rcp-test".to_string(),
            profile_level: Some("info".to_string()),
            dial9: Some(dial9),
            ..Default::default()
        },
        async |_admission| {
            let mut handles = Vec::new();
            for i in 0..4 {
                handles.push(tokio::spawn(async move {
                    let span = tracing::info_span!("dial9_e2e_work", worker = i);
                    let entered = span.enter();
                    let _ = burn_thread_cpu_ms(60);
                    drop(entered);
                    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
            Ok::<_, anyhow::Error>("ok".to_string())
        },
    );
    assert_eq!(summary.as_deref(), Some("ok"));
    let segments = find_trace_segments(dir.path(), "full-rcp-test-");
    assert!(
        segments
            .iter()
            .any(|path| path.to_string_lossy().ends_with(".bin.gz")),
        "expected symbolized and gzip-compressed segment, got {segments:?}"
    );
    let readers = read_all_segments(&segments);
    let mut poll_starts = 0usize;
    let mut task_spawns = 0usize;
    let mut cpu_samples = 0usize;
    let mut symbol_entries = 0usize;
    let mut span_events = 0usize;
    let mut process_events = 0usize;
    for reader in &readers {
        assert_eq!(
            reader
                .segment_metadata
                .get("rcp.identifier")
                .map(String::as_str),
            Some("rcp-test")
        );
        for event in &reader.all_events {
            match event {
                Dial9Event::PollStartEvent(_) => poll_starts += 1,
                Dial9Event::TaskSpawnEvent(_) => task_spawns += 1,
                Dial9Event::CpuSampleEvent(sample)
                    if sample.source == CpuSampleSource::CpuProfile =>
                {
                    cpu_samples += 1;
                }
                Dial9Event::Custom(custom) => {
                    if custom.name == "SymbolTableEntry" {
                        symbol_entries += 1;
                    }
                    if custom.name.starts_with("SpanEnter:")
                        && custom.name.contains("dial9_e2e_work")
                    {
                        span_events += 1;
                    }
                    if custom.name.contains("ProcessResourceUsage") {
                        process_events += 1;
                    }
                }
                _ => {}
            }
        }
    }
    assert!(poll_starts > 0, "expected PollStartEvent records");
    assert!(task_spawns > 0, "expected TaskSpawnEvent records");
    assert!(
        cpu_samples > 0,
        "expected CPU profile samples from 240ms of busy CPU time at 199 Hz"
    );
    assert!(
        symbol_entries > 0,
        "expected offline blazesym SymbolTableEntry records for CPU samples"
    );
    assert!(
        span_events >= 4,
        "expected >=4 dial9_e2e_work SpanEnter events, got {span_events}"
    );
    assert!(
        process_events > 0,
        "expected ProcessResourceUsageEvent snapshots"
    );
}

#[test]
fn ctimer_fallback_samples_and_symbolizes_with_cpu_only_scope() {
    if std::env::var_os(CHILD_MODE_ENV).is_none() {
        run_isolated_child(
            "ctimer_fallback_samples_and_symbolizes_with_cpu_only_scope",
            &[("DIAL9_FORCE_CTIMER", "1")],
        );
        return;
    }
    // run twice sequentially in one process to also verify main-thread ctimer cleanup
    for run_idx in 0..2 {
        let dir = tempfile::tempdir().unwrap();
        let prefix = dir.path().join(format!("ctimer{run_idx}"));
        let mut dial9 = common::Dial9Config::with_defaults(prefix.to_str().unwrap());
        dial9.scopes = common::Dial9Scopes {
            tokio: false,
            cpu: true,
            sched: false,
            process: false,
            tracing: false,
        };
        dial9.cpu_frequency_hz = 199;
        let identifier = format!("rcp-ctimer-{run_idx}");
        let summary = common::run::<_, String, anyhow::Error>(
            None,
            common::OutputConfig {
                quiet: true,
                ..Default::default()
            },
            common::RuntimeConfig {
                max_workers: 2,
                max_blocking_threads: 4,
            },
            common::ThrottleConfig::default(),
            common::TracingConfig {
                trace_identifier: identifier.clone(),
                dial9: Some(dial9),
                ..Default::default()
            },
            async |_admission| {
                let worker = tokio::spawn(async {
                    let _ = burn_thread_cpu_ms(120);
                });
                let blocking = tokio::task::spawn_blocking(|| burn_thread_cpu_ms(120));
                worker.await.unwrap();
                let _ = blocking.await.unwrap();
                Ok::<_, anyhow::Error>("ok".to_string())
            },
        );
        assert_eq!(summary.as_deref(), Some("ok"));
        let segments = find_trace_segments(dir.path(), &format!("ctimer{run_idx}-{identifier}-"));
        let readers = read_all_segments(&segments);
        let mut poll_starts = 0usize;
        let mut cpu_samples = 0usize;
        let mut symbol_entries = 0usize;
        let mut sampled_tids = std::collections::HashSet::new();
        for reader in &readers {
            assert_eq!(
                reader
                    .segment_metadata
                    .get("cpu.profile.backend")
                    .map(String::as_str),
                Some("ctimer")
            );
            for event in &reader.all_events {
                match event {
                    Dial9Event::PollStartEvent(_) => poll_starts += 1,
                    Dial9Event::CpuSampleEvent(sample)
                        if sample.source == CpuSampleSource::CpuProfile =>
                    {
                        cpu_samples += 1;
                        sampled_tids.insert(sample.tid);
                    }
                    Dial9Event::Custom(custom) if custom.name == "SymbolTableEntry" => {
                        symbol_entries += 1;
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(
            poll_starts, 0,
            "run {run_idx}: cpu-only scope must not record Tokio PollStartEvent records"
        );
        assert!(
            cpu_samples > 0,
            "run {run_idx}: ctimer fallback must record CPU samples"
        );
        assert!(
            sampled_tids.len() >= 2,
            "run {run_idx}: ctimer fallback must sample both worker and blocking threads (tids: {sampled_tids:?})"
        );
        assert!(
            symbol_entries > 0,
            "run {run_idx}: ctimer CPU samples must symbolize into SymbolTableEntry records"
        );
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end dial9 subprocess test verifying quiet mode and sequential recorder reuse"
)]
fn quiet_mode_records_dial9_tokio_and_tracing_spans_and_supports_sequential_runs() {
    if std::env::var_os(CHILD_MODE_ENV).is_none() {
        run_isolated_child(
            "quiet_mode_records_dial9_tokio_and_tracing_spans_and_supports_sequential_runs",
            &[],
        );
        return;
    }
    // first run: quiet mode with tokio + tracing scopes
    let dir1 = tempfile::tempdir().unwrap();
    let prefix1 = dir1.path().join("quiet");
    let mut dial9_1 = common::Dial9Config::with_defaults(prefix1.to_str().unwrap());
    dial9_1.scopes = common::Dial9Scopes {
        tokio: true,
        cpu: false,
        sched: false,
        process: false,
        tracing: true,
    };
    let res1 = common::run::<_, String, anyhow::Error>(
        None,
        common::OutputConfig {
            quiet: true,
            ..Default::default()
        },
        common::RuntimeConfig::default(),
        common::ThrottleConfig::default(),
        common::TracingConfig {
            trace_identifier: "quiet-1".to_string(),
            profile_level: Some("info".to_string()),
            dial9: Some(dial9_1),
            ..Default::default()
        },
        async |_admission| {
            tokio::spawn(async {
                let span = tracing::info_span!("quiet_traced_span");
                let _guard = span.enter();
                tokio::task::yield_now().await;
            })
            .await
            .unwrap();
            Ok::<_, anyhow::Error>("first".to_string())
        },
    );
    assert_eq!(res1.as_deref(), Some("first"));
    let segments1 = find_trace_segments(dir1.path(), "quiet-quiet-1-");
    let readers1 = read_all_segments(&segments1);
    let mut saw_poll = false;
    let mut saw_span = false;
    for reader in &readers1 {
        for event in &reader.all_events {
            match event {
                Dial9Event::PollStartEvent(_) => saw_poll = true,
                Dial9Event::Custom(custom)
                    if custom.name.starts_with("SpanEnter:")
                        && custom.name.contains("quiet_traced_span") =>
                {
                    saw_span = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_poll, "quiet mode must still record Tokio polls");
    assert!(
        saw_span,
        "quiet mode with tracing scope must record quiet_traced_span"
    );
    // second sequential run in the same process verifies SoleRecorderGuard release
    let dir2 = tempfile::tempdir().unwrap();
    let prefix2 = dir2.path().join("second");
    let mut dial9_2 = common::Dial9Config::with_defaults(prefix2.to_str().unwrap());
    dial9_2.scopes = common::Dial9Scopes {
        tokio: true,
        cpu: false,
        sched: false,
        process: false,
        tracing: false,
    };
    let res2 = common::run::<_, String, anyhow::Error>(
        None,
        common::OutputConfig {
            quiet: true,
            ..Default::default()
        },
        common::RuntimeConfig::default(),
        common::ThrottleConfig::default(),
        common::TracingConfig {
            trace_identifier: "quiet-2".to_string(),
            dial9: Some(dial9_2),
            ..Default::default()
        },
        async |_admission| {
            tokio::spawn(async {
                tokio::task::yield_now().await;
            })
            .await
            .unwrap();
            Ok::<_, anyhow::Error>("second".to_string())
        },
    );
    assert_eq!(res2.as_deref(), Some("second"));
    let segments2 = find_trace_segments(dir2.path(), "second-quiet-2-");
    let readers2 = read_all_segments(&segments2);
    assert!(
        readers2.iter().any(|reader| reader
            .all_events
            .iter()
            .any(|event| matches!(event, Dial9Event::PollStartEvent(_)))),
        "second sequential run must acquire recorder cleanly and record polls"
    );
}
