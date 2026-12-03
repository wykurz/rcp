//! `--output-format json` prints the summary as one JSON object; text stays the default.

use crate::fixtures::{create_test_file, setup_test_env};

const PROCESS_STATS: [&str; 7] = [
    "cpu_time_user_ms",
    "cpu_time_kernel_ms",
    "peak_rss_bytes",
    "voluntary_context_switches",
    "involuntary_context_switches",
    "minor_page_faults",
    "major_page_faults",
];

fn rcp(args: &[&str]) -> std::process::Output {
    let output = assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "rcp {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// A source tree of three files (3, 4 and 5 bytes) in two directories.
fn source_tree(src: &std::path::Path) -> std::path::PathBuf {
    let tree = src.join("tree");
    std::fs::create_dir_all(tree.join("sub")).unwrap();
    create_test_file(&tree.join("a"), "aaa", 0o644);
    create_test_file(&tree.join("b"), "bbbb", 0o644);
    create_test_file(&tree.join("sub").join("c"), "ccccc", 0o644);
    tree
}

#[tokio::test]
async fn json_progress_reports_completed_copies_on_stderr() {
    let (src, dst) = setup_test_env();
    common::filegen::filegen(
        common::get_progress(),
        &common::filegen::FileGenConfig::new(src.path(), vec![], 12, 1),
    )
    .await
    .unwrap();
    let output = rcp(&[
        "--progress-type=json-lines",
        "--progress-delay=50ms",
        "--max-files-in-flight=1",
        "--ops-throttle=25",
        "--summary",
        "--output-format=json",
        src.path().to_str().unwrap(),
        dst.path().join("copy").to_str().unwrap(),
    ]);
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["files_copied"], 12);
    let stderr = String::from_utf8(output.stderr).unwrap();
    let mut previous = None;
    let mut saw_partial = false;
    for line in stderr.lines() {
        let frame: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(frame.as_object().unwrap().len(), 4);
        assert_eq!(frame["schema"], "rcp-progress-v1");
        assert_eq!(frame["hard_links_created"], 0);
        let files = frame["files_copied"].as_u64().unwrap();
        let ns = frame["monotonic_ns"].as_u64().unwrap();
        assert!(files <= 12);
        if let Some((last_ns, last_files)) = previous {
            assert!(ns > last_ns && files >= last_files, "{stderr}");
        }
        previous = Some((ns, files));
        saw_partial |= (1..12).contains(&files);
    }
    assert!(saw_partial, "expected an in-flight count in {stderr}");
}

#[test]
fn json_progress_short_copy_exits_at_zero_and_long_intervals() {
    let (src, dst) = setup_test_env();
    let tree = source_tree(src.path());
    for delay in ["0s", "1h"] {
        let output = assert_cmd::Command::cargo_bin("rcp")
            .unwrap()
            .args(["--progress-type=json-lines", "--progress-delay", delay])
            .arg(&tree)
            .arg(dst.path().join(delay))
            .timeout(std::time::Duration::from_secs(5))
            .output()
            .unwrap();
        assert!(output.status.success(), "{delay}: {:?}", output.status);
        assert!(output.stdout.is_empty());
    }
}

#[test]
fn json_summary_of_a_local_copy_is_one_object_with_exact_counters_and_stats() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    let dst = dst_dir.path().join("copy");
    let output = rcp(&[
        "--summary",
        "--output-format",
        "json",
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
    ]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // nothing but the object: no text summary before it and no text statistics after it
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let summary: serde_json::Value = serde_json::from_str(stdout.trim_end()).unwrap();
    assert_eq!(summary["files_copied"], 3);
    assert_eq!(summary["bytes_copied"], 12);
    assert_eq!(summary["directories_created"], 2);
    assert_eq!(summary["files_unchanged"], 0);
    assert_eq!(summary["rm_summary"]["files_removed"], 0);
    assert!(summary["walltime_ms"].is_u64(), "{summary}");
    for key in PROCESS_STATS {
        assert!(
            summary[key].is_u64(),
            "missing or non-numeric {key}: {summary}"
        );
    }
    assert!(summary["peak_rss_bytes"].as_u64().unwrap() > 1024 * 1024);
    assert!(summary.get("remote").is_none(), "{summary}");
    assert!(dst.join("sub").join("c").exists());
}

#[test]
fn the_summary_is_text_unless_json_is_asked_for() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    for (index, format) in [None, Some("text")].into_iter().enumerate() {
        let dst = dst_dir.path().join(format!("copy-{index}"));
        let mut args = vec!["--summary"];
        if let Some(format) = format {
            args.extend(["--output-format", format]);
        }
        args.extend([src.to_str().unwrap(), dst.to_str().unwrap()]);
        let stdout = String::from_utf8(rcp(&args).stdout).unwrap();
        assert!(stdout.contains("files copied: 3"), "{stdout}");
        assert!(stdout.contains("walltime : "), "{stdout}");
        assert!(stdout.contains("context switches : "), "{stdout}");
        assert!(stdout.contains("page faults : "), "{stdout}");
        assert!(!stdout.contains('{'), "{stdout}");
    }
}

#[test]
fn the_format_alone_prints_no_summary() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    let dst = dst_dir.path().join("copy");
    let output = rcp(&[
        "--output-format",
        "json",
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
    ]);
    assert_eq!(String::from_utf8(output.stdout).unwrap(), "");
}

#[test]
fn an_unknown_format_is_rejected_before_any_work() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    let dst = dst_dir.path().join("copy");
    let output = assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--summary",
            "--output-format",
            "yaml",
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("possible values: text, json"), "{stderr}");
    assert!(!dst.exists());
}

#[test]
fn json_summary_is_the_last_line_of_stdout_after_everything_the_run_logs() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    let dst = dst_dir.path().join("copy");
    // at debug verbosity the histogram logger reports that it exits, which is after the copy
    let output = rcp(&[
        "-vv",
        "--summary",
        "--output-format",
        "json",
        "--auto-meta-throttle",
        "--auto-meta-histogram",
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
    ]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.contains("histogram-logger: exiting"),
        "the scenario needs a line logged while the run winds down: {stdout}"
    );
    let last = stdout.lines().last().expect("some output");
    let summary: serde_json::Value = serde_json::from_str(last)
        .unwrap_or_else(|error| panic!("the last line is not the object ({error}): {last}"));
    assert_eq!(summary["files_copied"], 3);
    assert!(summary["peak_rss_bytes"].is_u64(), "{summary}");
}

#[test]
fn verbose_alone_prints_the_summary_in_the_format_asked_for() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    let dst = dst_dir.path().join("copy");
    // verbose logging implies a summary, as it does in text
    let output = rcp(&[
        "-v",
        "--output-format",
        "json",
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
    ]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    let last = stdout.lines().last().expect("a summary line");
    let summary: serde_json::Value = serde_json::from_str(last).unwrap();
    assert_eq!(summary["files_copied"], 3);
    assert!(!stdout.contains("files copied: 3"), "{stdout}");
}

#[test]
fn a_failed_copy_reports_in_text_with_its_statistics_whatever_the_format() {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    // one file that cannot be read fails the run; the others are still copied
    create_test_file(&src.join("unreadable"), "secret", 0o000);
    for format in ["text", "json"] {
        let dst = dst_dir.path().join(format!("copy-{format}"));
        let output = assert_cmd::Command::cargo_bin("rcp")
            .unwrap()
            .args([
                "--summary",
                "--output-format",
                format,
                src.to_str().unwrap(),
                dst.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{format}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.contains("files copied: 3"), "{format}: {stdout}");
        for line in [
            "walltime : ",
            "cpu time : ",
            "peak RSS : ",
            "context switches : ",
            "page faults : ",
        ] {
            assert!(stdout.contains(line), "{format}: no {line:?} in {stdout}");
        }
        // no object: a reader that expects one must see that there is none
        assert!(
            !stdout.lines().any(|line| line.starts_with('{')),
            "{format}: {stdout}"
        );
    }
}

/// Runs rcp on a copy that fails: [`source_tree`] with one more file that cannot be read. The
/// other three files are still copied unless the run is told to stop at the first error.
///
/// Whether an error is printed with a backtrace is the environment's choice (`RUST_BACKTRACE`),
/// and a CI runner makes another than a developer's shell: the test makes it here.
fn failed_copy_in(options: &[&str], backtrace: bool) -> std::process::Output {
    let (src_dir, dst_dir) = setup_test_env();
    let src = source_tree(src_dir.path());
    create_test_file(&src.join("unreadable"), "secret", 0o000);
    let mut command = assert_cmd::Command::cargo_bin("rcp").unwrap();
    command.env_remove("RUST_LIB_BACKTRACE");
    if backtrace {
        command.env("RUST_BACKTRACE", "1");
    } else {
        command.env_remove("RUST_BACKTRACE");
    }
    let output = command
        .args(options)
        .arg(&src)
        .arg(dst_dir.path().join("copy"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{options:?}");
    output
}

fn failed_copy(options: &[&str]) -> std::process::Output {
    failed_copy_in(options, false)
}

#[test]
fn a_failed_copy_prints_the_summary_it_was_asked_for_under_quiet() {
    // a failed run reports in text whatever the format, so the same holds for both
    for format in ["text", "json"] {
        let output = failed_copy(&["--quiet", "--summary", "--output-format", format]);
        let stdout = String::from_utf8(output.stdout).unwrap();
        // the summary of what was copied, as a run without --quiet prints it after its error
        assert!(stdout.starts_with("copy:\n-----\n"), "{format}: {stdout}");
        assert!(stdout.contains("files copied: 3"), "{format}: {stdout}");
        assert!(stdout.contains("\nwalltime : "), "{format}: {stdout}");
        // --quiet hides the error, and nothing else
        assert!(!stdout.contains("Permission denied"), "{format}: {stdout}");
        assert!(output.stderr.is_empty(), "{format}");
    }
}

#[test]
fn a_copy_stopped_at_its_first_error_prints_the_summary_under_quiet() {
    let output = failed_copy(&["--quiet", "--summary", "--fail-early"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // how many files were copied before the error is a matter of timing; that the summary is there is not
    assert!(stdout.starts_with("copy:\n-----\n"), "{stdout}");
    assert!(stdout.contains("\nfiles copied: "), "{stdout}");
    assert!(!stdout.contains("Permission denied"), "{stdout}");
    assert!(output.stderr.is_empty());
}

#[test]
fn a_failed_copy_prints_its_error_and_then_the_summary() {
    for options in [&["--summary"][..], &["--summary", "--fail-early"]] {
        let output = failed_copy(options);
        let stdout = String::from_utf8(output.stdout).unwrap();
        // the error, an empty line and the summary: one after the other
        assert!(
            stdout.contains("for reading: Permission denied (os error 13)\n\ncopy:\n-----\n"),
            "{options:?}: {stdout}"
        );
        assert!(stdout.contains("\nwalltime : "), "{options:?}: {stdout}");
    }
}

#[test]
fn a_backtrace_stays_with_the_error_of_a_failed_copy() {
    // asked for a backtrace, a run prints it after its error and before the summary
    let output = failed_copy_in(&["--summary"], true);
    let stdout = String::from_utf8(output.stdout).unwrap();
    let error = stdout.find("for reading: Permission denied (os error 13)\n");
    let backtrace = stdout.find("\nStack backtrace:\n");
    let summary = stdout.find("\n\ncopy:\n-----\n");
    assert!(
        error.is_some() && error < backtrace && backtrace < summary,
        "{error:?} {backtrace:?} {summary:?}: {stdout}"
    );
    // --quiet hides it with the error
    let output = failed_copy_in(&["--quiet", "--summary"], true);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.starts_with("copy:\n-----\n"), "{stdout}");
    assert!(!stdout.contains("Stack backtrace"), "{stdout}");
}

#[test]
fn quiet_alone_prints_nothing_for_a_failed_copy() {
    let output = failed_copy(&["--quiet"]);
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stderr.is_empty());
}
