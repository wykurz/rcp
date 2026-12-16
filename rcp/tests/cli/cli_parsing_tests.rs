//! CLI Argument Parsing Compatibility Tests
//!
//! These tests verify that command-line arguments are parsed correctly and maintain backward compatibility.
//! The focus is on ensuring that argument values, aliases, and formats continue to work as expected across versions.
//!
//! Tests in this file should NOT be modified to match new behavior unless it's intentional and documented in the changelog.
//! Breaking changes here indicate potential issues for existing users.

use assert_cmd::Command;
use predicates::prelude::PredicateBooleanExt;

fn rcp() -> Command {
    Command::cargo_bin("rcp").unwrap()
}

fn rcpd() -> Command {
    Command::cargo_bin("rcpd").unwrap()
}

async fn plain_preview_fixture() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    std::fs::create_dir(&source).unwrap();
    common::filegen::filegen(
        common::get_progress(),
        &common::filegen::FileGenConfig::new(&source, vec![], 1, 16),
    )
    .await
    .unwrap();
    temp
}

#[tokio::test]
async fn plain_preview_reports_existing_destination_without_overwrite() {
    let temp = plain_preview_fixture().await;
    let root = temp.path().canonicalize().unwrap();
    let source = root.join("source");
    let source_bytes = std::fs::read(source.join("file0")).unwrap();
    let destination = root.join("destination");
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(destination.join("file0"), b"existing destination").unwrap();
    for strict in [false, true] {
        if strict && !common::safedir::openat2_available() {
            continue;
        }
        let mut command = rcp();
        if strict {
            command.arg("--require-toctou-safe");
        }
        command
            .arg("--dry-run=brief")
            .args([&source, &destination])
            .assert()
            .success()
            .stdout(predicates::str::contains(format!(
                "would copy dir {source:?} -> {destination:?}"
            )))
            .stdout(predicates::str::contains(format!(
                "would copy file {:?} -> {:?}",
                source.join("file0"),
                destination.join("file0")
            )));
        assert_eq!(std::fs::read(source.join("file0")).unwrap(), source_bytes);
        assert_eq!(
            std::fs::read(destination.join("file0")).unwrap(),
            b"existing destination"
        );
        assert_eq!(std::fs::read_dir(&destination).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn strict_plain_preview_accepts_unreadable_destination_parents() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: `geteuid` is always safe to call and has no preconditions.
    let is_root = unsafe { libc::geteuid() } == 0;
    if !common::safedir::openat2_available() || is_root {
        return;
    }
    let temp = plain_preview_fixture().await;
    let root = temp.path().canonicalize().unwrap();
    let source = root.join("source");
    let source_bytes = std::fs::read(source.join("file0")).unwrap();
    let parent = root.join("parent");
    let destination = parent.join("destination");
    std::fs::create_dir(&parent).unwrap();
    for mode in [0o111, 0o000] {
        for overwrite in [false, true] {
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(mode)).unwrap();
            let mut command = rcp();
            command.args(["--require-toctou-safe", "--dry-run=brief"]);
            if overwrite {
                command.arg("--overwrite");
            }
            let assert = command.args([&source, &destination]).assert();
            let actual_mode = std::fs::metadata(&parent).unwrap().permissions().mode() & 0o777;
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert
                .success()
                .stdout(predicates::str::contains(format!(
                    "would copy dir {source:?} -> {destination:?}"
                )))
                .stdout(predicates::str::contains(format!(
                    "would copy file {:?} -> {:?}",
                    source.join("file0"),
                    destination.join("file0")
                )));
            assert_eq!(actual_mode, mode);
            assert_eq!(std::fs::read_dir(&parent).unwrap().count(), 0);
            assert_eq!(std::fs::read(source.join("file0")).unwrap(), source_bytes);
        }
    }
}

#[tokio::test]
async fn strict_plain_preview_rejects_symlinked_destination_prefix() {
    if !common::safedir::openat2_available() {
        return;
    }
    let temp = plain_preview_fixture().await;
    let root = temp.path().canonicalize().unwrap();
    let source = root.join("source");
    let target = root.join("target");
    let prefix = root.join("prefix");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("sentinel"), b"keep target").unwrap();
    std::os::unix::fs::symlink(&target, &prefix).unwrap();
    for overwrite in [false, true] {
        for filtered in [false, true] {
            let mut command = rcp();
            command.args(["--require-toctou-safe", "--dry-run=brief"]);
            if overwrite {
                command.arg("--overwrite");
            }
            if filtered {
                command.arg("--exclude=source");
            }
            command
                .arg(&source)
                .arg(prefix.join("destination"))
                .assert()
                .failure()
                .stdout(predicates::str::contains("os error 40"))
                .stdout(predicates::str::contains("would ").not());
            assert_eq!(std::fs::read_link(&prefix).unwrap(), target);
            assert_eq!(
                std::fs::read(target.join("sentinel")).unwrap(),
                b"keep target"
            );
            assert_eq!(std::fs::read_dir(&target).unwrap().count(), 1);
        }
    }
}

#[tokio::test]
async fn real_run_refuses_existing_destination_without_overwrite() {
    let temp = plain_preview_fixture().await;
    let root = temp.path().canonicalize().unwrap();
    let source = root.join("source");
    let source_bytes = std::fs::read(source.join("file0")).unwrap();
    let destination = root.join("destination");
    std::fs::create_dir(&destination).unwrap();
    std::fs::write(destination.join("file0"), b"existing destination").unwrap();
    for strict in [false, true] {
        if strict && !common::safedir::openat2_available() {
            continue;
        }
        let mut command = rcp();
        if strict {
            command.arg("--require-toctou-safe");
        }
        command
            .args([&source, &destination])
            .assert()
            .failure()
            .stdout(predicates::str::contains("already exists"))
            .stdout(predicates::str::contains("rerun the same command").not());
        assert_eq!(std::fs::read(source.join("file0")).unwrap(), source_bytes);
        assert_eq!(
            std::fs::read(destination.join("file0")).unwrap(),
            b"existing destination"
        );
        assert_eq!(std::fs::read_dir(&destination).unwrap().count(), 1);
    }
}

#[test]
fn local_copy_writes_scoped_timings_without_verbose_logging() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    std::fs::write(&src, b"timing fixture").unwrap();
    rcp()
        .arg(format!(
            "--timings={}",
            temp.path().join("timing").display()
        ))
        .args([&src, &dst])
        .assert()
        .success();
    assert_eq!(std::fs::read(dst).unwrap(), b"timing fixture");
    let reports: Vec<_> = std::fs::read_dir(temp.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    assert_eq!(reports.len(), 1);
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&reports[0]).unwrap()).unwrap();
    assert_eq!(report["schema_version"], 1);
    let scope = report["scopes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|scope| scope["name"] == "operation")
        .expect("the whole copy must have a scoped measurement");
    assert_eq!(scope["count"], 1);
    assert_eq!(scope["finished"], 1);
    assert_eq!(scope["interrupted"], 0);
    assert!(scope["total_seconds"].as_f64().unwrap() > 0.0);
}

#[test]
fn timings_flags_are_accepted_by_both_remote_roles() {
    for command in [&mut rcp(), &mut rcpd()] {
        command
            .args([
                "--timings=/tmp/rcp-timing-help",
                "--timings-detail",
                "--help",
            ])
            .assert()
            .success();
    }
}

#[test]
fn quiet_copy_still_writes_explicitly_requested_timings() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("src");
    std::fs::write(&src, b"quiet timing fixture").unwrap();
    rcp()
        .arg("--quiet")
        .arg(format!(
            "--timings={}",
            temp.path().join("timing").display()
        ))
        .args([src, temp.path().join("dst")])
        .assert()
        .success()
        .stdout("")
        .stderr("");
    assert!(std::fs::read_dir(temp.path()).unwrap().any(|entry| {
        entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|ext| ext == "json")
    }));
}

#[test]
fn rcp_parses_finite_and_unlimited_max_files_in_flight_before_help() {
    rcp()
        .args(["--max-files-in-flight=1", "--help"])
        .assert()
        .success();
    rcp()
        .args(["--max-files-in-flight=unlimited", "--help"])
        .assert()
        .success();
    rcp()
        .args(["--max-files-in-flight=0", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

#[test]
fn rcpd_parses_finite_and_unlimited_max_files_in_flight_before_help() {
    rcpd()
        .args(["--max-files-in-flight=1", "--help"])
        .assert()
        .success();
    rcpd()
        .args(["--max-files-in-flight=unlimited", "--help"])
        .assert()
        .success();
    rcpd()
        .args(["--max-files-in-flight=0", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

#[test]
fn rcp_rejects_zero_remote_copy_timeout_before_help() {
    rcp()
        .args(["--remote-copy-conn-timeout-sec=0", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

#[test]
fn rcpd_rejects_zero_remote_copy_timeout_before_help() {
    rcpd()
        .args(["--remote-copy-conn-timeout-sec=0", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

#[test]
fn rcpd_rejects_removed_explicit_unlimited_internal_flag() {
    rcpd()
        .args([
            "--role=source",
            "--explicit-unlimited-files-in-flight",
            "--help",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains(
            "unexpected argument '--explicit-unlimited-files-in-flight'",
        ));
}

#[test]
fn rcpd_cli_validation_failure_is_a_single_typed_startup_refusal() {
    let output = rcpd()
        .args(["--role=source", "--max-files-in-flight=0"])
        .output()
        .expect("rcpd validation failure must complete");
    assert_eq!(
        output.status.code(),
        Some(2),
        "validation must exit with Clap's code"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let lines: Vec<_> = stderr.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "startup refusal must be one stderr line: {stderr:?}"
    );
    assert!(
        lines[0].starts_with("RCP_ERROR "),
        "startup refusal must be typed: {stderr:?}"
    );
    assert!(
        lines[0].contains("value must be at least 1"),
        "startup refusal must retain the validation reason: {stderr:?}"
    );
}

fn assert_effective_remote_parallelism_help(command: &mut Command) {
    let output = command
        .arg("--help")
        .output()
        .expect("help command must run");
    assert!(output.status.success(), "help command must succeed");
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(
        help.contains("Effective data streams are min(--max-files-in-flight, --max-connections)."),
        "help must describe the effective stream intersection: {help}"
    );
    assert!(
        help.contains("Pending capacity is effective data streams × pending-writes-multiplier."),
        "help must derive pending capacity from effective streams: {help}"
    );
    assert!(
        help.contains("Maximum concurrent data connections (default: 100)"),
        "help must retain the configured connection ceiling and its default: {help}"
    );
    assert!(
        help.contains(
            "Local automatic defaults resolve from available CPU parallelism on this host"
        ),
        "help must identify where local automatic limits resolve: {help}"
    );
    assert!(
        help.contains(
            "Remote automatic limits resolve on the source rcpd and are adopted by the destination."
        ),
        "remote help must identify where automatic limits resolve: {help}"
    );
}

#[test]
fn rcp_help_describes_effective_remote_parallelism() {
    assert_effective_remote_parallelism_help(&mut rcp());
}

#[test]
fn rcpd_help_describes_effective_remote_parallelism() {
    assert_effective_remote_parallelism_help(&mut rcpd());
}

#[test]
fn legacy_max_open_files_warns_for_local_copies() {
    let temp = tempfile::tempdir().expect("temporary directory must be created");
    let source = temp.path().join("source");
    let finite_destination = temp.path().join("finite-destination");
    let unlimited_destination = temp.path().join("unlimited-destination");
    std::fs::write(&source, b"x").expect("source file must be written");
    rcp()
        .args([
            "--max-open-files=1",
            source.to_str().unwrap(),
            finite_destination.to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(predicates::str::contains("--max-open-files is deprecated"));
    rcp()
        .args([
            "--max-open-files=0",
            source.to_str().unwrap(),
            unlimited_destination.to_str().unwrap(),
        ])
        .assert()
        .success()
        .stdout(
            predicates::str::contains("descriptor safety")
                .and(predicates::str::contains("--max-files-in-flight=unlimited")),
        );
}

#[test]
fn max_file_limit_names_conflict() {
    rcp()
        .args([
            "--max-files-in-flight=1",
            "--max-open-files=1",
            "/tmp/source",
            "/tmp/destination",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
}

#[test]
fn test_remote_direct_rcpd_legacy_warning_leaves_connection_record_on_stderr() {
    assert_direct_rcpd_readiness_first(&["--max-open-files=0".to_string()]);
}

#[test]
fn test_remote_direct_rcpd_accepts_explicit_unlimited_file_admission() {
    assert_direct_rcpd_readiness_first(&["--max-files-in-flight=unlimited".to_string()]);
}

#[test]
fn test_remote_direct_rcpd_automatic_capacity_failure_uses_stderr_startup_record() {
    let multiplier = usize::MAX.to_string();
    let output = rcpd()
        .args([
            "--role=source",
            "--no-encryption",
            &format!("--pending-writes-multiplier={multiplier}"),
        ])
        .output()
        .expect("rcpd capacity refusal must complete");
    assert!(!output.status.success(), "invalid capacity must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("RCP_ERROR "),
        "startup refusal must own the first stderr record: {stderr:?}"
    );
    assert!(
        stderr.contains("pending file capacity"),
        "startup record must retain the capacity cause: {stderr:?}"
    );
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("pending file capacity"),
        "the fatal startup cause must not be hidden in the stdout log stream"
    );
}

#[test]
fn test_remote_direct_rcpd_histogram_target_failure_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let target_arg = format!("--auto-meta-histogram-log={}", target.path().display());
    let output = rcpd()
        .args(["--role=source", "--no-encryption", &target_arg])
        .output()
        .expect("rcpd histogram target refusal must complete");
    assert!(
        !output.status.success(),
        "invalid histogram target must fail"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("RCP_ERROR "),
        "startup refusal must own the first stderr record: {stderr:?}"
    );
    assert!(
        stderr.contains("is a directory; expected a file path"),
        "startup record must retain the histogram target cause: {stderr:?}"
    );
}

fn assert_direct_rcpd_tracing_target_failure(options: &[&str], expected_cause: &str) {
    let output = rcpd()
        .args(["--role=source", "--no-encryption"])
        .args(options)
        .output()
        .expect("rcpd tracing target refusal must complete");
    assert!(!output.status.success(), "invalid tracing target must fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.starts_with("RCP_ERROR "),
        "startup refusal must own the first stderr record: {stderr:?}"
    );
    assert!(
        stderr.contains(expected_cause),
        "startup record must retain the tracing target cause: {stderr:?}"
    );
}

#[test]
fn test_remote_direct_rcpd_debug_log_target_failure_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let prefix = target.path().join("missing").join("rcpd-log");
    assert_direct_rcpd_tracing_target_failure(
        &[&format!("--debug-log-prefix={}", prefix.display())],
        "failed to create debug log file",
    );
}

#[test]
fn test_remote_direct_rcpd_chrome_trace_target_failure_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let prefix = target.path().join("missing").join("trace");
    assert_direct_rcpd_tracing_target_failure(
        &[&format!("--chrome-trace={}", prefix.display())],
        "failed to create Chrome trace file",
    );
}

#[test]
fn test_remote_direct_rcpd_timings_target_failure_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let prefix = target.path().join("missing").join("timings");
    assert_direct_rcpd_tracing_target_failure(
        &[&format!("--timings={}", prefix.display())],
        "timing",
    );
}

#[test]
fn test_remote_direct_rcpd_invalid_profile_level_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let prefix = target.path().join("trace");
    assert_direct_rcpd_tracing_target_failure(
        &[
            &format!("--chrome-trace={}", prefix.display()),
            "--profile-level=invalid",
        ],
        "Invalid --profile-level 'invalid'",
    );
}

#[test]
fn test_remote_direct_rcpd_dial9_target_failure_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let blocker = target.path().join("not-a-dir");
    std::fs::write(&blocker, b"x").unwrap();
    let prefix = blocker.join("dial9");
    assert_direct_rcpd_tracing_target_failure(
        &[&format!("--dial9-trace={}", prefix.display())],
        "failed to initialize dial9 trace directory",
    );
}

#[test]
fn test_remote_direct_rcpd_dial9_invalid_scope_uses_stderr_startup_record() {
    let target = tempfile::tempdir().unwrap();
    let prefix = target.path().join("dial9");
    assert_direct_rcpd_tracing_target_failure(
        &[
            &format!("--dial9-trace={}", prefix.display()),
            "--dial9-trace-scope=sched",
        ],
        "requires 'tokio'",
    );
}

fn assert_direct_rcpd_readiness_first(extra: &[String]) -> std::process::Output {
    use std::io::BufRead;

    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("rcpd"))
        .args([
            "--role=source",
            "--no-encryption",
            "--remote-copy-conn-timeout-sec=1",
        ])
        .args(extra)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("rcpd must start");
    let stderr = child.stderr.take().expect("rcpd stderr must be piped");
    let (line_tx, line_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = std::io::BufReader::new(stderr);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = line_tx.send(line);
    });
    let first_stderr = line_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("rcpd must announce its listener before the watchdog deadline");
    assert!(
        first_stderr.starts_with("RCP_READY "),
        "readiness must own the first stderr line, got {first_stderr:?}"
    );
    drop(child.stdin.take());
    child
        .wait_with_output()
        .expect("rcpd must exit after stdin closes")
}

#[test]
fn test_remote_direct_rcpd_chrome_trace_leaves_connection_record_on_stderr() {
    let temp = tempfile::tempdir().unwrap();
    let prefix = temp.path().join("trace");
    assert_direct_rcpd_readiness_first(&[format!("--chrome-trace={}", prefix.display())]);
}

#[test]
fn test_remote_direct_rcpd_timings_leave_connection_record_on_stderr() {
    let temp = tempfile::tempdir().unwrap();
    let prefix = temp.path().join("timings");
    assert_direct_rcpd_readiness_first(&[format!("--timings={}", prefix.display())]);
}

#[test]
fn test_remote_direct_rcpd_flamegraph_leaves_connection_record_on_stderr() {
    let temp = tempfile::tempdir().unwrap();
    let prefix = temp.path().join("flame");
    assert_direct_rcpd_readiness_first(&[format!("--flamegraph={}", prefix.display())]);
}

#[test]
fn test_remote_direct_rcpd_tokio_console_leaves_connection_record_on_stderr() {
    assert_direct_rcpd_readiness_first(&[
        "--tokio-console".to_string(),
        "--tokio-console-port=0".to_string(),
    ]);
}

#[test]
fn test_remote_direct_rcpd_dial9_leaves_connection_record_on_stderr() {
    let temp = tempfile::tempdir().unwrap();
    let prefix = temp.path().join("dial9");
    assert_direct_rcpd_readiness_first(&[
        format!("--dial9-trace={}", prefix.display()),
        "--dial9-trace-scope=tokio,cpu".to_string(),
    ]);
}

#[test]
fn test_remote_direct_rcpd_exits_when_master_stdin_heartbeats_stop() {
    use std::io::BufRead;
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("rcpd"))
        .args([
            "--role=source",
            "--remote-keepalive-sec=1",
            "--remote-copy-conn-timeout-sec=15",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("rcpd must start with encryption enabled and no --master-cert-fp");
    let stderr = child.stderr.take().expect("rcpd stderr must be piped");
    let (line_tx, line_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = std::io::BufReader::new(stderr);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = line_tx.send(line);
    });
    let first_stderr = line_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("rcpd must announce readiness");
    let parts: Vec<&str> = first_stderr.split_whitespace().collect();
    assert_eq!(parts.first().copied(), Some("RCP_READY"));
    assert_eq!(
        parts.get(1).map(|fp| fp.len()),
        Some(64),
        "encrypted rcpd must emit a 64-hex SHA-256 fingerprint, got {first_stderr:?}"
    );
    // keep stdin open without sending any hello or heartbeat: rcpd must time out under
    // --remote-keepalive-sec=1 rather than hanging for --remote-copy-conn-timeout-sec=15
    let _keep_stdin_open = child.stdin.take();
    let started = std::time::Instant::now();
    let output = child
        .wait_with_output()
        .expect("rcpd must exit after keepalive timeout");
    assert_eq!(
        output.status.code(),
        Some(1),
        "rcpd should exit cleanly with code 1 (not abort on closed stderr) when heartbeats stop: {:?}",
        output.status
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "rcpd took too long to time out on missing heartbeats: {:?}",
        started.elapsed()
    );
    // stdout must carry only valid framed RcpdToMaster messages (empty or startup tracing frames),
    // never stray plaintext error output
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut stream = remote::streams::RecvStream::new(std::io::Cursor::new(output.stdout));
        while let Some(frame) = stream
            .recv_object::<remote::protocol::RcpdToMaster>()
            .await
            .expect("rcpd stdout must contain only valid binary RcpdToMaster frames")
        {
            assert!(
                matches!(frame, remote::protocol::RcpdToMaster::Tracing(_)),
                "unexpected non-tracing frame before MasterHello: {frame:?}"
            );
        }
    });
}

fn create_filled_pipe() -> (std::io::PipeReader, std::io::PipeWriter, usize) {
    use std::io::Write as _;
    use std::os::fd::AsRawFd as _;
    let (stdout_read, mut stdout_write) = std::io::pipe().unwrap();
    // fill the stdout pipe until full so rcpd's stdout writer blocks on backpressure
    let write_fd = stdout_write.as_raw_fd();
    // SAFETY: `write_fd` is a valid open pipe file descriptor owned by `stdout_write`.
    let orig_flags = unsafe { libc::fcntl(write_fd, libc::F_GETFL) };
    assert!(orig_flags >= 0, "F_GETFL failed");
    // SAFETY: `write_fd` is a valid open pipe fd and `F_SETFL` takes an `int` flags argument.
    let set_nonblock =
        unsafe { libc::fcntl(write_fd, libc::F_SETFL, orig_flags | libc::O_NONBLOCK) };
    assert_eq!(set_nonblock, 0, "F_SETFL O_NONBLOCK failed");
    let pad_chunk = [0u8; 4096];
    let mut pad_bytes = 0usize;
    loop {
        match stdout_write.write(&pad_chunk) {
            Ok(0) => break,
            Ok(n) => pad_bytes += n,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(err) => panic!("unexpected error pre-filling stdout pipe: {err}"),
        }
    }
    assert!(pad_bytes > 0, "pipe must hold pre-filled padding bytes");
    // SAFETY: `write_fd` is still open and `orig_flags` came from `F_GETFL` on the same fd.
    let restore_flags = unsafe { libc::fcntl(write_fd, libc::F_SETFL, orig_flags) };
    assert_eq!(
        restore_flags, 0,
        "restoring blocking mode on stdout pipe failed"
    );
    (stdout_read, stdout_write, pad_bytes)
}

#[test]
fn test_remote_direct_rcpd_drains_chrome_trace_notice_on_pre_hello_eof_under_backpressure() {
    use std::io::{BufRead, Read};
    let temp = tempfile::tempdir().unwrap();
    let trace_prefix = temp.path().join("chrome-trace");
    let (mut stdout_read, stdout_write, pad_bytes) = create_filled_pipe();
    let mut child = std::process::Command::new(assert_cmd::cargo::cargo_bin("rcpd"))
        .args([
            "--role=source",
            &format!("--chrome-trace={}", trace_prefix.display()),
            "--remote-keepalive-sec=15",
            "--remote-copy-conn-timeout-sec=15",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::from(stdout_write))
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("rcpd must start with --chrome-trace");
    let stderr = child.stderr.take().expect("rcpd stderr must be piped");
    let (line_tx, line_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = std::io::BufReader::new(stderr);
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        let _ = line_tx.send(line);
        // keep draining stderr so rcpd never blocks on stderr writes
        let mut sink = Vec::new();
        let _ = reader.read_to_end(&mut sink);
    });
    let first_stderr = line_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("rcpd must announce readiness");
    assert!(
        first_stderr.starts_with("RCP_READY "),
        "unexpected readiness line: {first_stderr:?}"
    );
    // close stdin before MasterHello while stdout is still full (simulating destination failure)
    drop(child.stdin.take());
    // keep stdout non-writable briefly, then resume reading well inside the 5s trace drain grace
    std::thread::sleep(std::time::Duration::from_millis(150));
    let mut pad_discard = vec![0u8; pad_bytes];
    stdout_read
        .read_exact(&mut pad_discard)
        .expect("must drain pre-filled padding bytes");
    let mut framed_bytes = Vec::new();
    stdout_read
        .read_to_end(&mut framed_bytes)
        .expect("must read drained rcpd stdout frames");
    let status = child.wait().expect("rcpd must exit after pre-hello EOF");
    assert_eq!(
        status.code(),
        Some(1),
        "rcpd should exit with code 1 after pre-hello EOF: {status:?}"
    );
    assert!(
        !framed_bytes.is_empty(),
        "pre-hello EOF must drain queued Chrome trace notice when stdout becomes writable"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let notices = rt.block_on(async {
        let mut stream = remote::streams::RecvStream::new(std::io::Cursor::new(framed_bytes));
        let mut messages = Vec::new();
        while let Some(frame) = stream
            .recv_object::<remote::protocol::RcpdToMaster>()
            .await
            .expect("rcpd stdout must contain only valid binary RcpdToMaster frames")
        {
            match frame {
                remote::protocol::RcpdToMaster::Tracing(
                    common::remote_tracing::TracingMessage::Log { message, .. },
                ) => messages.push(message),
                remote::protocol::RcpdToMaster::Tracing(_) => {}
                other => panic!("unexpected non-tracing frame before MasterHello: {other:?}"),
            }
        }
        messages
    });
    assert!(
        notices
            .iter()
            .any(|msg| msg.contains("Chrome trace will be written to:")),
        "expected Chrome trace startup notice after pre-hello EOF drain, got: {notices:?}"
    );
}

/// Test that --help output is generated without errors
#[test]
fn test_help_runs() {
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--help")
        .assert()
        .success();
}

/// Test --version flag works
#[test]
fn test_version_runs() {
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--version")
        .assert()
        .success();
}

/// Test --protocol-version flag works and returns valid JSON with git info
#[cfg_attr(rcp_nix_sandbox, ignore = "Nix source build has no Git metadata")]
#[test]
fn test_protocol_version_has_git_info() {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .arg("--protocol-version")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let output_str = String::from_utf8(output).expect("output should be valid UTF-8");
    let version: serde_json::Value =
        serde_json::from_str(&output_str).expect("output should be valid JSON");

    // verify semantic version is present
    assert!(
        version["semantic"].is_string(),
        "semantic version should be present"
    );
    assert!(
        !version["semantic"].as_str().unwrap().is_empty(),
        "semantic version should not be empty"
    );

    // verify git info is populated (this catches build.rs not being activated)
    assert!(
        version["git_describe"].is_string(),
        "git_describe should be present when building from git repo (check that build.rs is activated in remote/Cargo.toml)"
    );
    assert!(
        version["git_hash"].is_string(),
        "git_hash should be present when building from git repo (check that build.rs is activated in remote/Cargo.toml)"
    );
}

/// Test that rcpd also has --protocol-version with git info
#[cfg_attr(rcp_nix_sandbox, ignore = "Nix source build has no Git metadata")]
#[test]
fn test_rcpd_protocol_version_has_git_info() {
    let output = Command::cargo_bin("rcpd")
        .unwrap()
        .arg("--protocol-version")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let output_str = String::from_utf8(output).expect("output should be valid UTF-8");
    let version: serde_json::Value =
        serde_json::from_str(&output_str).expect("output should be valid JSON");

    // verify git info is populated for rcpd too
    assert!(
        version["git_describe"].is_string(),
        "rcpd git_describe should be present (check that build.rs is activated in remote/Cargo.toml)"
    );
    assert!(
        version["git_hash"].is_string(),
        "rcpd git_hash should be present (check that build.rs is activated in remote/Cargo.toml)"
    );
}

/// Test that --protocol-version after -- is treated as a filename (Unix convention)
#[test]
fn test_protocol_version_after_separator_is_filename() {
    // with --protocol-version after --, it should be treated as a filename
    // and require both source and destination paths
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["--", "--protocol-version"])
        .assert()
        .failure(); // should fail because we need src and dst

    let out = output.get_output();
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    let stdout = String::from_utf8(out.stdout.clone()).unwrap();

    // should complain about missing paths, not print version JSON
    // error might be on stdout or stderr
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("must specify") || combined.contains("required"),
        "should complain about missing arguments, got stdout: '{stdout}', stderr: '{stderr}'"
    );
}

/// Test that --protocol-version works when it appears before --
#[test]
fn test_protocol_version_before_separator_works() {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["--protocol-version", "--", "some-file"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let output_str = String::from_utf8(output).expect("output should be valid UTF-8");
    // should be valid JSON (version output)
    let _version: serde_json::Value =
        serde_json::from_str(&output_str).expect("output should be valid JSON");
}

// ============================================================================
// ProgressType Argument Parsing Tests
// ============================================================================
//
// These tests verify that all historical formats for --progress-type continue
// to be accepted. This is critical for backward compatibility.

/// Test that the original "auto" format is accepted
#[test]
fn test_progress_type_auto_lowercase() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "auto", "--help"])
        .assert()
        .success();
}

/// Test that the "Auto" capitalized alias is accepted (backward compatibility)
#[test]
fn test_progress_type_auto_capitalized() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "Auto", "--help"])
        .assert()
        .success();
}

/// Test that the original `ProgressBar` PascalCase format is accepted.
#[test]
fn test_progress_type_progress_bar_pascal_case() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "ProgressBar", "--help"])
        .assert()
        .success();
}

/// Test that the new `progress-bar` kebab-case alias is accepted.
#[test]
fn test_progress_type_progress_bar_kebab_case() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "progress-bar", "--help"])
        .assert()
        .success();
}

/// Test that the original `TextUpdates` PascalCase format is accepted.
#[test]
fn test_progress_type_text_updates_pascal_case() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "TextUpdates", "--help"])
        .assert()
        .success();
}

/// Test that the new "text-updates" kebab-case alias is accepted
#[test]
fn test_progress_type_text_updates_kebab_case() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "text-updates", "--help"])
        .assert()
        .success();
}

/// Test that invalid progress type values are rejected with appropriate error
#[test]
fn test_progress_type_invalid_value() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-type", "invalid-value", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid value 'invalid-value'"));
}

// ============================================================================
// Boolean Flag Tests
// ============================================================================

/// Test that --preserve flag is accepted
#[test]
fn test_preserve_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--preserve", "--help"])
        .assert()
        .success();
}

/// Test that short -p for --preserve works
#[test]
fn test_preserve_short_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-p", "--help"])
        .assert()
        .success();
}

/// Test that --overwrite flag is accepted
#[test]
fn test_overwrite_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--overwrite", "--help"])
        .assert()
        .success();
}

/// Test that short -o for --overwrite works
#[test]
fn test_overwrite_short_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-o", "--help"])
        .assert()
        .success();
}

/// Test that --fail-early flag is accepted
#[test]
fn test_fail_early_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--fail-early", "--help"])
        .assert()
        .success();
}

/// Test that short -e for --fail-early works
#[test]
fn test_fail_early_short_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-e", "--help"])
        .assert()
        .success();
}

/// Test that --dereference flag is accepted
#[test]
fn test_dereference_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--dereference", "--help"])
        .assert()
        .success();
}

/// Test that short -L for --dereference works
#[test]
fn test_dereference_short_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-L", "--help"])
        .assert()
        .success();
}

/// Test that --progress flag is accepted
#[test]
fn test_progress_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress", "--help"])
        .assert()
        .success();
}

/// Test that --summary flag is accepted
#[test]
fn test_summary_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--summary", "--help"])
        .assert()
        .success();
}

/// Test that --quiet flag is accepted
#[test]
fn test_quiet_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--quiet", "--help"])
        .assert()
        .success();
}

/// Test that short -q for --quiet works
#[test]
fn test_quiet_short_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-q", "--help"])
        .assert()
        .success();
}

// ============================================================================
// Verbose Flag Tests
// ============================================================================

/// Test that -v for verbose works
#[test]
fn test_verbose_single() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-v", "--help"])
        .assert()
        .success();
}

/// Test that -vv for more verbose works
#[test]
fn test_verbose_double() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-vv", "--help"])
        .assert()
        .success();
}

/// Test that -vvv for trace level works
#[test]
fn test_verbose_triple() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-vvv", "--help"])
        .assert()
        .success();
}

/// Test that --verbose long form works
#[test]
fn test_verbose_long_form() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--verbose", "--help"])
        .assert()
        .success();
}

// ============================================================================
// Value-based Argument Tests
// ============================================================================

/// Test that --max-workers accepts numeric values
#[test]
fn test_max_workers_numeric() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--max-workers", "4", "--help"])
        .assert()
        .success();
}

/// Test that --max-workers accepts 0 (special meaning: use defaults)
#[test]
fn test_max_workers_zero() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--max-workers", "0", "--help"])
        .assert()
        .success();
}

/// Test that --ops-throttle accepts numeric values
#[test]
fn test_ops_throttle_numeric() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--ops-throttle", "100", "--help"])
        .assert()
        .success();
}

/// Test that --chunk-size accepts byte size values
#[test]
fn test_chunk_size_bytes() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--chunk-size", "4096", "--help"])
        .assert()
        .success();
}

/// Test that --progress-delay accepts duration strings
#[test]
fn test_progress_delay_duration() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress-delay", "500ms", "--help"])
        .assert()
        .success();
}

/// Test that --overwrite-compare accepts comma-separated values
#[test]
fn test_overwrite_compare_values() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--overwrite-compare", "size,mtime", "--help"])
        .assert()
        .success();
}

/// Test default --overwrite-compare value is accepted
#[test]
fn test_overwrite_compare_default() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--overwrite-compare", "size,mtime", "--help"])
        .assert()
        .success();
}

// ============================================================================
// Overwrite Filter Tests
// ============================================================================

/// Test that --overwrite-filter=newer is accepted with --overwrite
#[test]
fn test_overwrite_filter_newer_with_overwrite() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--overwrite", "--overwrite-filter", "newer", "--help"])
        .assert()
        .success();
}

/// Test that --overwrite-filter without --overwrite (or --delete) fails
#[test]
fn test_overwrite_filter_requires_overwrite() {
    // The error is now a runtime check (stdout) rather than a clap parse error (stderr),
    // because --overwrite-filter also works with --delete. Check any output for the message.
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--overwrite-filter", "newer", "/tmp/src", "/tmp/dst"])
        .assert()
        .failure()
        .stdout(predicates::str::contains(
            "--overwrite-filter requires --overwrite",
        ));
}

/// Test that --overwrite-filter rejects invalid values
#[test]
fn test_overwrite_filter_invalid_value() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--overwrite",
            "--overwrite-filter",
            "oldest",
            "/tmp/src",
            "/tmp/dst",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid value 'oldest'"));
}

/// Test that --ignore-existing flag is accepted
#[test]
fn test_ignore_existing_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--ignore-existing", "--help"])
        .assert()
        .success();
}

/// Test that --ignore-existing conflicts with --overwrite
#[test]
fn test_ignore_existing_conflicts_with_overwrite() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--ignore-existing", "--overwrite", "/tmp/src", "/tmp/dst"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("--overwrite"));
}

// ============================================================================
// Argument Combination Tests
// ============================================================================

/// Test that multiple flags can be combined
#[test]
fn test_multiple_flags_combined() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--preserve",
            "--overwrite",
            "--progress",
            "--summary",
            "--help",
        ])
        .assert()
        .success();
}

/// Test that short flags can be combined
#[test]
fn test_short_flags_combined() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["-pov", "--help"])
        .assert()
        .success();
}

/// Test combining progress-type with progress flag (should work)
#[test]
fn test_progress_type_with_progress_flag() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--progress", "--progress-type", "TextUpdates", "--help"])
        .assert()
        .success();
}

// ============================================================================
// Flag Conflict Tests
// ============================================================================

/// Test that --quiet and --verbose are mutually exclusive (should fail)
#[test]
fn test_quiet_and_verbose_conflict() {
    // This test documents expected behavior - quiet and verbose should conflict
    // Note: The actual conflict check happens at runtime in common::run()
    // so this test just ensures both flags are parseable
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--quiet", "--verbose", "--help"])
        .assert()
        .success(); // parsing succeeds, conflict detected at runtime
}

// ============================================================================
// Preserve Settings Format Tests
// ============================================================================

/// Test that --preserve-settings accepts file type with attributes
#[test]
fn test_preserve_settings_file_format() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--preserve-settings", "f:uid,gid,time", "--help"])
        .assert()
        .success();
}

/// Test that --preserve-settings accepts octal mode mask
#[test]
fn test_preserve_settings_octal_mode() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--preserve-settings", "f:0755", "--help"])
        .assert()
        .success();
}

/// Test that --preserve-settings accepts multiple types
#[test]
fn test_preserve_settings_multiple_types() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--preserve-settings",
            "f:uid,gid,time,0777 d:uid,gid,time,0755",
            "--help",
        ])
        .assert()
        .success();
}

/// Test that --preserve-settings accepts "all" preset
#[test]
fn test_preserve_settings_all_preset() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--preserve-settings", "all", "--help"])
        .assert()
        .success();
}

/// Test that --preserve-settings accepts "none" preset
#[test]
fn test_preserve_settings_none_preset() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--preserve-settings", "none", "--help"])
        .assert()
        .success();
}

// ============================================================================
// Remote Copy Argument Tests
// ============================================================================

/// Test that --port-ranges accepts range format
#[test]
fn test_port_ranges_single() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--port-ranges", "8000-8999", "--help"])
        .assert()
        .success();
}

/// Test that --port-ranges accepts multiple ranges
#[test]
fn test_port_ranges_multiple() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--port-ranges", "8000-8999,10000-10999", "--help"])
        .assert()
        .success();
}

/// Test that --remote-copy-conn-timeout-sec accepts numeric values
#[test]
fn test_remote_copy_timeout() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--remote-copy-conn-timeout-sec", "30", "--help"])
        .assert()
        .success()
        .stdout(predicates::str::contains("remote SSH setup"))
        .stdout(predicates::str::contains("binary discovery"))
        .stdout(predicates::str::contains("daemon readiness"));
}

/// Test that --remote-keepalive-sec accepts a budget and the disabling 0
#[test]
fn test_remote_keepalive_sec() {
    for value in ["45", "0"] {
        Command::cargo_bin("rcp")
            .unwrap()
            .args(["--remote-keepalive-sec", value, "--help"])
            .assert()
            .success();
    }
}

// ============================================================================
// TOCTOU Safety Flag Tests
// ============================================================================

/// Test that --toctou-check exits without performing the copy
#[test]
fn toctou_check_exits_without_operating() {
    // should exit (with any code) without needing valid src/dst
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["--toctou-check", "/nonexistent-src", "/nonexistent-dst"])
        .output()
        .expect("failed to run rcp");
    // must not hang and must produce output about TOCTOU
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("TOCTOU"),
        "expected TOCTOU verdict in stdout, got: {stdout}"
    );
    // prove it stopped at the linter and did NOT proceed into the copy: a
    // --toctou-check verdict prints to stdout and exits before operating, so there
    // is no operation-side error (e.g. about the nonexistent source) on stderr.
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.is_empty(),
        "--toctou-check must not proceed into operation (stderr should be empty), got: {stderr}"
    );
}

/// Test that --toctou-check -L reports not safe
#[test]
fn toctou_check_with_dereference_reports_not_safe() {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["-L", "--toctou-check", "/tmp/src", "/tmp/dst"])
        .output()
        .expect("failed to run rcp");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("NOT SAFE"),
        "expected NOT SAFE with -L, got: {stdout}"
    );
    assert!(
        !output.status.success(),
        "--toctou-check -L should exit non-zero"
    );
}

/// Test that --toctou-check without -L reports safe on Linux
#[cfg(target_os = "linux")]
#[test]
fn toctou_check_without_dereference_reports_safe_on_linux() {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["--toctou-check", "/tmp/src", "/tmp/dst"])
        .output()
        .expect("failed to run rcp");
    let stdout = String::from_utf8_lossy(&output.stdout);
    // on Linux without -L the verdict should be SAFE
    assert!(
        stdout.contains("SAFE") && !stdout.contains("NOT SAFE"),
        "expected SAFE (without NOT SAFE) on Linux without -L, got: {stdout}"
    );
    assert!(
        output.status.success(),
        "--toctou-check without -L should exit 0 on Linux"
    );
}

/// Test that --require-toctou-safe -L refuses to run
#[test]
fn require_toctou_safe_refuses_with_dereference() {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(["-L", "--require-toctou-safe", "/tmp/src", "/tmp/dst"])
        .output()
        .expect("failed to run rcp");
    assert!(
        !output.status.success(),
        "--require-toctou-safe -L should exit non-zero"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Refusing") || stdout.contains("not TOCTOU-safe"),
        "expected refusal message, got: {stdout}"
    );
}

/// Test that --toctou-check and --require-toctou-safe conflict
#[test]
fn toctou_check_and_require_toctou_safe_conflict() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--toctou-check",
            "--require-toctou-safe",
            "/tmp/src",
            "/tmp/dst",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("--require-toctou-safe"));
}

/// `--max-connections=0` must be rejected: a zero-size connection pool / zero
/// pending-file budget (`effective_streams * multiplier`) would deadlock the remote source.
/// Regression for PR #247 review — the nonzero parser was previously wired only to
/// `--pending-writes-multiplier`, not `--max-connections`.
#[test]
fn test_max_connections_zero_rejected() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--max-connections=0", "/tmp/src", "/tmp/dst"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

/// `--pending-writes-multiplier=0` is likewise rejected (the sibling nonzero
/// validation that was already wired — locked in here alongside max-connections).
#[test]
fn test_pending_writes_multiplier_zero_rejected() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--pending-writes-multiplier=0", "/tmp/src", "/tmp/dst"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

/// --require-toctou-safe refuses a relative operand: the strict operand contract
/// requires absolute, lexically normal paths
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_rejects_relative_operand() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "rel/src", "/tmp/dst"])
        .assert()
        .failure()
        .stdout(predicates::str::contains("absolute"));
}

/// --require-toctou-safe refuses an operand containing a `..` component
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_rejects_dotdot_operand() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "/tmp/../src", "/tmp/dst"])
        .assert()
        .failure()
        .stdout(predicates::str::contains("`..` component"));
}

/// --require-toctou-safe refuses home-relative and relative remote operands: the
/// raw path part (tilde NOT expanded, host stripped) must be absolute as written.
/// Covers a real remote host with `~`, a force-remote localhost `~`, and a
/// relative path via the localhost escape hatch.
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_rejects_home_relative_remote_operand() {
    // a real remote host with a tilde source: `host:~/src` → raw part `~/src` → not absolute
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "examplehost:~/src", "/abs/dst"])
        .assert()
        .failure()
        .stdout(predicates::str::contains("absolute"));
    // --force-remote makes `localhost:~/src` a genuine remote tilde operand → rejected
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--require-toctou-safe",
            "--force-remote",
            "localhost:~/src",
            "examplehost:/abs/dst",
        ])
        .assert()
        .failure()
        .stdout(predicates::str::contains("absolute"));
    // a relative path via the localhost escape hatch → raw part `rel/src` → not absolute
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "localhost:rel/src", "/abs/dst"])
        .assert()
        .failure()
        .stdout(predicates::str::contains("absolute"));
}

/// --toctou-check keeps its verdict-based exit code for operands that
/// --require-toctou-safe would refuse, but notes the strict-form violation
#[cfg(target_os = "linux")]
#[test]
fn toctou_check_notes_strict_form_violation_without_failing() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--toctou-check", "rel/src", "/tmp/dst"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "--require-toctou-safe would refuse",
        ));
}

/// --require-toctou-safe with fully-resolved absolute operands performs the copy
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_copies_with_resolved_absolute_operands() {
    if !common::safedir::openat2_available() {
        eprintln!("skipping: this kernel lacks openat2(2), --require-toctou-safe refuses");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    // canonicalize: TMPDIR itself may contain symlinked components (e.g. under
    // nix-shell), which strict resolution would — correctly — refuse
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir(tmp.join("src")).unwrap();
    std::fs::write(tmp.join("src/a.txt"), b"hello").unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(tmp.join("src"))
        .arg(tmp.join("dst"))
        .assert()
        .success();
    assert_eq!(std::fs::read(tmp.join("dst/a.txt")).unwrap(), b"hello");
}

/// `--require-toctou-safe` fails closed when an operand path crosses a symlink:
/// the strict open resolves `RESOLVE_NO_SYMLINKS` and gets `ELOOP`.
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(tmp.join("real/src")).unwrap();
    std::fs::write(tmp.join("real/src/a.txt"), b"x").unwrap();
    std::os::unix::fs::symlink(tmp.join("real"), tmp.join("link")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(tmp.join("link/src"))
        .arg(tmp.join("dst"))
        .assert()
        .failure();
    assert!(
        !tmp.join("dst").exists(),
        "nothing must be copied through a symlinked prefix"
    );
}

/// Without --require-toctou-safe a symlinked prefix is followed normally (the
/// documented trusted-boundary default is unchanged)
#[test]
fn symlinked_prefix_followed_without_require_toctou_safe() {
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(tmp.join("real/src")).unwrap();
    std::fs::write(tmp.join("real/src/a.txt"), b"x").unwrap();
    std::os::unix::fs::symlink(tmp.join("real"), tmp.join("link")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg(tmp.join("link/src"))
        .arg(tmp.join("dst"))
        .assert()
        .success();
    assert_eq!(std::fs::read(tmp.join("dst/a.txt")).unwrap(), b"x");
}

/// --require-toctou-safe fails closed on a symlinked prefix even when a filter
/// would skip the root: the strict operand open runs before the root filter
/// short-circuit (regression test for the filter early-return bypass)
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_prefix_even_when_filter_excludes_root() {
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(tmp.join("real/src")).unwrap();
    std::fs::write(tmp.join("real/src/a.txt"), b"x").unwrap();
    std::os::unix::fs::symlink(tmp.join("real"), tmp.join("link")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--exclude=src"])
        .arg(tmp.join("link/src"))
        .arg(tmp.join("dst"))
        .assert()
        .failure();
    assert!(!tmp.join("dst").exists());
}

/// A symlink OPERAND under --require-toctou-safe keeps the tools' non--L
/// semantics: it is copied as the link object itself, never followed
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_copies_symlink_operand_as_link() {
    if !common::safedir::openat2_available() {
        eprintln!("skipping: this kernel lacks openat2(2), --require-toctou-safe refuses");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::write(tmp.join("target.txt"), b"payload").unwrap();
    std::os::unix::fs::symlink("target.txt", tmp.join("link")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(tmp.join("link"))
        .arg(tmp.join("out"))
        .assert()
        .success();
    let out_meta = std::fs::symlink_metadata(tmp.join("out")).unwrap();
    assert!(
        out_meta.file_type().is_symlink(),
        "the destination must be the copied LINK, not the followed target"
    );
    assert_eq!(
        std::fs::read_link(tmp.join("out")).unwrap(),
        std::path::PathBuf::from("target.txt")
    );
}

/// An excluded source under an execute-only (searchable, not readable) parent skips
/// cleanly on the default path: the root filter classifies via a path stat and must
/// not require opening the parent directory for read (regression test — the strict
/// mode's pre-filter parent open must stay strict-only)
#[test]
fn filtered_out_root_skips_under_execute_only_parent() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(tmp.join("parent/src")).unwrap();
    std::fs::write(tmp.join("parent/src/a.txt"), b"x").unwrap();
    std::fs::set_permissions(tmp.join("parent"), std::fs::Permissions::from_mode(0o111)).unwrap();
    let assert = Command::cargo_bin("rcp")
        .unwrap()
        .arg("--exclude=src")
        .arg(tmp.join("parent/src"))
        .arg(tmp.join("dst"))
        .assert();
    // restore permissions before asserting so the tempdir cleanup works either way
    std::fs::set_permissions(tmp.join("parent"), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert.success();
    assert!(!tmp.join("dst").exists());
}

/// --require-toctou-safe validates the raw filesystem path part of each operand
/// (`host:` prefix stripped, tilde NOT expanded); the `localhost:/abs` colon escape
/// hatch yields an absolute `/abs`, so it is accepted.
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_accepts_localhost_colon_escape_hatch() {
    if !common::safedir::openat2_available() {
        eprintln!("skipping: this kernel lacks openat2(2), --require-toctou-safe refuses");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tmp = tmp.path().canonicalize().unwrap();
    std::fs::create_dir(tmp.join("src")).unwrap();
    std::fs::write(tmp.join("src/a.txt"), b"hello").unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(format!("localhost:{}", tmp.join("src").display()))
        .arg(format!("localhost:{}", tmp.join("dst").display()))
        .assert()
        .success();
    assert_eq!(std::fs::read(tmp.join("dst/a.txt")).unwrap(), b"hello");
}

// ── Strict destination-prefix validation ─────────────────────────────────────
// each case must fail closed even when a source filter bypasses later filesystem work.

/// Helper: a canonicalized tempdir with `real/` (a dir) and `link -> real` (a symlinked prefix).
#[cfg(target_os = "linux")]
fn symlinked_dst_prefix_fixture() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(base.join("src")).unwrap();
    std::fs::write(base.join("src/a.txt"), b"x").unwrap();
    std::fs::create_dir_all(base.join("real")).unwrap();
    std::os::unix::fs::symlink(base.join("real"), base.join("link")).unwrap();
    tmp
}

/// A symlinked DESTINATION prefix fails closed even when the SOURCE root is filtered out
/// (the up-front dst validation runs before the source-filter early-return).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_dst_prefix_when_source_filtered() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = symlinked_dst_prefix_fixture();
    let base = tmp.path().canonicalize().unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--exclude=src"])
        .arg(base.join("src"))
        .arg(base.join("link/out"))
        .assert()
        .failure();
    assert!(!base.join("real/out").exists());
}

/// A symlinked DESTINATION prefix fails closed with a trailing-slash destination
/// (the conditional CLI "already exists" check is skipped there; the engine still validates).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_dst_prefix_with_trailing_slash() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = symlinked_dst_prefix_fixture();
    let base = tmp.path().canonicalize().unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(base.join("src"))
        .arg(format!("{}/", base.join("link").display()))
        .assert()
        .failure();
    assert!(!base.join("real/src").exists());
}

/// A symlinked DESTINATION prefix fails closed with --overwrite (the CLI check is skipped there).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_dst_prefix_with_overwrite() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = symlinked_dst_prefix_fixture();
    let base = tmp.path().canonicalize().unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--overwrite"])
        .arg(base.join("src"))
        .arg(base.join("link/out"))
        .assert()
        .failure();
    assert!(!base.join("real/out").exists());
}

/// A symlinked DESTINATION prefix fails closed in --dry-run (which otherwise touches no dst).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_dry_run_refuses_symlinked_dst_prefix() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = symlinked_dst_prefix_fixture();
    let base = tmp.path().canonicalize().unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--dry-run=brief"])
        .arg(base.join("src"))
        .arg(base.join("link/out"))
        .assert()
        .failure();
}

/// `--dry-run --delete` onto a destination that is itself a final symlink must SUCCEED (the final
/// symlink is a replaceable operand, not an intermediate-prefix violation): the dry-run
/// --ignore-existing probes are gated off, so no child spuriously fails with ELOOP.
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_dry_run_delete_onto_final_symlink_succeeds() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(base.join("src")).unwrap();
    std::fs::write(base.join("src/a.txt"), b"x").unwrap();
    std::fs::write(base.join("src/b.txt"), b"y").unwrap();
    // the destination operand's FINAL component is a symlink (to a real dir); its prefix is clean
    std::fs::create_dir_all(base.join("realdst")).unwrap();
    std::os::unix::fs::symlink(base.join("realdst"), base.join("dstlink")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--dry-run=brief", "--delete"])
        .arg(base.join("src"))
        .arg(base.join("dstlink"))
        .assert()
        .success();
}

/// A symlinked SOURCE prefix fails closed even when the source root is filtered out
/// (the source parent is opened+validated up front, before the filter early-return).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_refuses_symlinked_src_prefix_when_filtered() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(base.join("real/src")).unwrap();
    std::fs::write(base.join("real/src/a.txt"), b"x").unwrap();
    std::os::unix::fs::symlink(base.join("real"), base.join("link")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--exclude=src"])
        .arg(base.join("link/src"))
        .arg(base.join("dst"))
        .assert()
        .failure();
    assert!(!base.join("dst").exists());
}

/// --require-toctou-safe rejects a home-relative `~/…` operand: its expansion is
/// environment-dependent, so the raw path part (`~/src`) is not absolute as written
/// and must be refused (the linter validates the pre-tilde-expansion string).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_rejects_tilde_operand() {
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "~/src", "/abs/dst"])
        .env("HOME", "/tmp/attacker")
        .assert()
        .failure()
        .stdout(predicates::str::contains("absolute"));
}

/// The `localhost:/abs` colon escape hatch keeps its absolute path and is accepted
/// under --require-toctou-safe (regression guard alongside the tilde rejection).
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_accepts_localhost_escape_after_tilde_fix() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    std::fs::create_dir(base.join("src")).unwrap();
    std::fs::write(base.join("src/a.txt"), b"x").unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--require-toctou-safe")
        .arg(format!("localhost:{}", base.join("src").display()))
        .arg(base.join("dst"))
        .assert()
        .success();
    assert_eq!(std::fs::read(base.join("dst/a.txt")).unwrap(), b"x");
}

/// Strict `--dry-run --delete` must exit 0 (like the real run) when a destination
/// intermediate is a symlink the real run would replace with a directory — the
/// below-root prune reopen skips such entries instead of failing with ELOOP.
#[cfg(target_os = "linux")]
#[test]
fn require_toctou_safe_dry_run_delete_over_replaced_intermediate_symlink() {
    if !common::safedir::openat2_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().canonicalize().unwrap();
    std::fs::create_dir_all(base.join("src/child/grand")).unwrap();
    std::fs::write(base.join("src/child/grand/f.txt"), b"x").unwrap();
    std::fs::create_dir_all(base.join("other/grand/extra")).unwrap();
    std::fs::create_dir(base.join("dst")).unwrap();
    // dst/child is a symlink the real --overwrite run would replace with a directory
    std::os::unix::fs::symlink(base.join("other"), base.join("dst/child")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--require-toctou-safe",
            "--dry-run=brief",
            "--overwrite",
            "--delete",
        ])
        .arg(base.join("src"))
        .arg(base.join("dst"))
        .assert()
        .success();
    // the real run indeed succeeds and leaves the symlink target untouched
    std::fs::remove_dir_all(base.join("dst")).unwrap();
    std::fs::create_dir(base.join("dst")).unwrap();
    std::os::unix::fs::symlink(base.join("other"), base.join("dst/child")).unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--overwrite", "--delete"])
        .arg(base.join("src"))
        .arg(base.join("dst"))
        .assert()
        .success();
}

#[test]
fn test_remote_transport_cli_flags_validation_and_help() {
    let help = Command::cargo_bin("rcp")
        .unwrap()
        .arg("--help")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let help_text = String::from_utf8(help).unwrap();
    for flag in [
        "--remote-transport",
        "--ssh-tunnels",
        "--ssh-forward-agent",
        "--remote-direct-probe-timeout-sec",
    ] {
        assert!(
            help_text.contains(flag),
            "expected {flag} in `rcp --help` output"
        );
    }
    // reject invalid transport mode
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--remote-transport=invalid", "/tmp/a", "/tmp/b"])
        .assert()
        .failure();
    // reject zero tunnel count
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--ssh-tunnels=0", "/tmp/a", "/tmp/b"])
        .assert()
        .failure();
    // reject zero probe timeout
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--remote-direct-probe-timeout-sec=0", "/tmp/a", "/tmp/b"])
        .assert()
        .failure();
}

#[test]
fn test_remote_bandwidth_limit_cli_parsing_and_local_copy_passthrough() {
    let help = Command::cargo_bin("rcp")
        .unwrap()
        .arg("--help")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let help_text = String::from_utf8(help).unwrap();
    assert!(
        help_text.contains("--remote-bandwidth-limit"),
        "expected --remote-bandwidth-limit in `rcp --help` output"
    );
    // valid byte and bit rate spellings parse before --help
    for valid in [
        "0",
        "100MiB/s",
        "50MB",
        "500KiB/s",
        "1Gbps",
        "500Mbps",
        "100Mbit/s",
    ] {
        Command::cargo_bin("rcp")
            .unwrap()
            .args([&format!("--remote-bandwidth-limit={valid}"), "--help"])
            .assert()
            .success();
    }
    // invalid and sub-byte non-zero values are rejected at CLI parse time
    for invalid in ["", "-10MB/s", "7bps", "0.5B/s", "100Mbps/s", "nonsense"] {
        Command::cargo_bin("rcp")
            .unwrap()
            .args([
                &format!("--remote-bandwidth-limit={invalid}"),
                "/tmp/src",
                "/tmp/dst",
            ])
            .assert()
            .failure()
            .stderr(predicates::str::contains("--remote-bandwidth-limit"));
    }
    // accepted and ignored on purely local copies (consistent with other remote copy options)
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.txt");
    let dst = dir.path().join("dst.txt");
    std::fs::write(&src, "local copy data").unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .args(["--remote-bandwidth-limit=10MiB/s"])
        .args([&src, &dst])
        .assert()
        .success();
    assert_eq!(std::fs::read(&dst).unwrap(), b"local copy data");
}

#[test]
fn test_overwrite_compare_content_cli_and_local_copy() {
    for spec in ["content", "mode,content", "size,mtime,content"] {
        rcp()
            .args([&format!("--overwrite-compare={spec}"), "--help"])
            .assert()
            .success();
    }
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src.txt");
    let dst = dir.path().join("dst.txt");
    std::fs::write(&src, "same bytes").unwrap();
    std::fs::write(&dst, "same bytes").unwrap();
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    filetime::set_file_mtime(&src, new).unwrap();
    filetime::set_file_mtime(&dst, old).unwrap();
    let output = rcp()
        .args([
            "--overwrite",
            "--overwrite-compare=content",
            "--summary",
            "--output-format=json",
        ])
        .args([&src, &dst])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let summary: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(summary["files_unchanged"], 1);
    assert_eq!(summary["files_copied"], 0);
    assert_eq!(summary["bytes_copied"], 0);
    // now change bytes with same size and same mtime -> must overwrite
    std::fs::write(&src, "DIFF bytes").unwrap();
    filetime::set_file_mtime(&src, old).unwrap();
    let output = rcp()
        .args([
            "--overwrite",
            "--overwrite-compare=content",
            "--summary",
            "--output-format=json",
        ])
        .args([&src, &dst])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let summary: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(summary["files_unchanged"], 0);
    assert_eq!(summary["files_copied"], 1);
    assert_eq!(summary["bytes_copied"], 10);
    assert_eq!(std::fs::read(&dst).unwrap(), b"DIFF bytes");
}
