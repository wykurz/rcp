//! Integration tests for the `rrm` CLI binary.

use assert_cmd::Command;
use std::os::unix::fs::symlink;

fn rrm() -> Command {
    Command::cargo_bin("rrm").unwrap()
}
fn set_mtime_age(path: &std::path::Path, age: std::time::Duration) {
    let past = filetime::FileTime::from_system_time(std::time::SystemTime::now() - age);
    filetime::set_file_mtime(path, past).unwrap();
}

#[test]
fn check_rrm_help() {
    rrm().arg("--help").assert().success();
}

#[test]
fn removes_files_and_directory_tree() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    let sub = root.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(root.join("a.txt"), b"aa").unwrap();
    std::fs::write(sub.join("b.txt"), b"bb").unwrap();
    let out = rrm().arg("--summary").arg(&root).assert().success();
    assert!(!root.exists(), "the whole tree must be removed");
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("files removed: 2"), "stdout was: {stdout}");
    assert!(
        stdout.contains("directories removed: 2"),
        "stdout was: {stdout}"
    );
}

#[test]
fn dry_run_removes_nothing() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    std::fs::create_dir(&root).unwrap();
    let f = root.join("a.txt");
    std::fs::write(&f, b"x").unwrap();
    rrm()
        .args(["--dry-run", "brief"])
        .arg(&root)
        .assert()
        .success();
    assert!(f.exists(), "--dry-run must not remove anything");
}

#[test]
fn modified_before_spares_recent_removes_old() {
    // entry filter: entries at least <threshold> old are removed, more recent ones are spared. the
    // directory's own mtime is made old too, so the time filter makes it ELIGIBLE for removal — yet
    // it must be retained (exit 0) because the spared child leaves it non-empty. that is the
    // documented ENOTEMPTY edge, distinct from skipping a too-recent directory; "directories
    // skipped: 0" below pins that it was the non-empty path, not a time-filter skip. mtimes are
    // pinned rather than raced against the cutoff via sleep, so the comparison is deterministic.
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    std::fs::create_dir(&root).unwrap();
    let old = root.join("old.txt");
    let fresh = root.join("fresh.txt");
    std::fs::write(&old, b"x").unwrap();
    std::fs::write(&fresh, b"x").unwrap();
    set_mtime_age(&old, std::time::Duration::from_hours(2));
    set_mtime_age(&fresh, std::time::Duration::from_mins(1));
    // set the directory's mtime last so the file writes above don't bump it back to "now"
    set_mtime_age(&root, std::time::Duration::from_hours(2));
    let out = rrm()
        .args(["--modified-before", "1h", "--summary"])
        .arg(&root)
        .assert()
        .success();
    assert!(!old.exists(), "the old entry must be removed");
    assert!(fresh.exists(), "the recent entry must be spared");
    assert!(
        root.exists(),
        "a non-empty directory retained for a spared child must not be an error"
    );
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains("files removed: 1"), "stdout was: {stdout}");
    assert!(stdout.contains("files skipped: 1"), "stdout was: {stdout}");
    assert!(
        stdout.contains("directories removed: 0"),
        "stdout was: {stdout}"
    );
    assert!(
        stdout.contains("directories skipped: 0"),
        "the eligible-but-non-empty dir must be retained via ENOTEMPTY, not a time-filter skip; \
         stdout was: {stdout}"
    );
}

#[test]
fn exclude_filter_spares_matching_entries() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    std::fs::create_dir(&root).unwrap();
    let keep = root.join("keep.keep");
    let gone = root.join("gone.txt");
    std::fs::write(&keep, b"x").unwrap();
    std::fs::write(&gone, b"x").unwrap();
    rrm()
        .args(["--exclude", "*.keep"])
        .arg(&root)
        .assert()
        .success();
    assert!(keep.exists(), "*.keep must be excluded from removal");
    assert!(!gone.exists(), "a non-excluded file must be removed");
    assert!(
        root.exists(),
        "the directory is retained because it still holds the excluded file"
    );
}

#[test]
fn include_filter_removes_only_matches() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    std::fs::create_dir(&root).unwrap();
    let target = root.join("trash.tmp");
    let kept = root.join("keep.txt");
    std::fs::write(&target, b"x").unwrap();
    std::fs::write(&kept, b"x").unwrap();
    rrm()
        .args(["--include", "*.tmp"])
        .arg(&root)
        .assert()
        .success();
    assert!(!target.exists(), "an included *.tmp file must be removed");
    assert!(kept.exists(), "a non-matching file must be spared");
    assert!(
        root.exists(),
        "the directory is retained because it still holds the spared file"
    );
}

#[test]
fn removes_symlink_without_following_target() {
    let d = tempfile::tempdir().unwrap();
    let target = d.path().join("target.txt");
    std::fs::write(&target, b"important").unwrap();
    let link = d.path().join("link");
    symlink(&target, &link).unwrap();
    rrm().arg(&link).assert().success();
    assert!(
        std::fs::symlink_metadata(&link).is_err(),
        "the symlink itself must be removed"
    );
    assert!(target.exists(), "the symlink target must be left intact");
}

#[test]
fn fails_on_nonexistent_path() {
    let d = tempfile::tempdir().unwrap();
    rrm()
        .arg(d.path().join("does-not-exist"))
        .assert()
        .failure();
}

/// Runs rrm on a tree of three files (12 bytes) and on a path that does not exist: the tree is
/// removed, and the run fails.
fn failed_removal(options: &[&str]) -> std::process::Output {
    let d = tempfile::tempdir().unwrap();
    let tree = d.path().join("tree");
    std::fs::create_dir_all(tree.join("sub")).unwrap();
    for (name, content) in [("a", "aaa"), ("b", "bbbb"), ("sub/c", "ccccc")] {
        std::fs::write(tree.join(name), content).unwrap();
    }
    // whether an error is printed with a backtrace is the environment's choice, and a CI runner
    // makes another than a developer's shell: none here
    let output = rrm()
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LIB_BACKTRACE")
        .args(options)
        .arg(&tree)
        .arg(d.path().join("does-not-exist"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{options:?}");
    assert!(!tree.exists(), "{options:?}");
    output
}

#[test]
fn a_failed_removal_prints_the_summary_it_was_asked_for_under_quiet() {
    let output = failed_removal(&["--quiet", "--summary"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // the summary of what was removed, as a run without --quiet prints it after its error
    assert!(
        stdout.starts_with("bytes removed: 12 B\nfiles removed: 3\n"),
        "{stdout}"
    );
    assert!(stdout.contains("\nwalltime : "), "{stdout}");
    // --quiet hides the error, and nothing else
    assert!(!stdout.contains("No such file"), "{stdout}");
    assert!(output.stderr.is_empty());
}

#[test]
fn a_removal_stopped_at_its_first_error_prints_the_summary_under_quiet() {
    let d = tempfile::tempdir().unwrap();
    let output = rrm()
        .args(["--quiet", "--summary", "--fail-early"])
        .arg(d.path().join("does-not-exist"))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.starts_with("bytes removed: 0 B\nfiles removed: 0\n"),
        "{stdout}"
    );
    assert!(!stdout.contains("No such file"), "{stdout}");
    assert!(output.stderr.is_empty());
}

#[test]
fn a_failed_removal_prints_its_error_and_then_the_summary() {
    let output = failed_removal(&["--summary"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // the error, an empty line and the summary: one after the other
    assert!(
        stdout.contains("No such file or directory (os error 2)\n\nbytes removed: 12 B\n"),
        "{stdout}"
    );
    assert!(stdout.contains("\nwalltime : "), "{stdout}");
}

#[test]
fn quiet_alone_prints_nothing_for_a_failed_removal() {
    let output = failed_removal(&["--quiet"]);
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stderr.is_empty());
}

#[cfg(target_env = "musl")]
#[test]
fn created_before_rejected_on_musl() {
    // static musl builds cannot read btime, so --created-before must fail fast rather than
    // silently skip every entry (guarded by common::filter::reject_created_before_on_musl).
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    rrm()
        .args(["--created-before", "1d"])
        .arg(d.path())
        .assert()
        .failure()
        .stderr(predicates::str::contains("not supported on musl"));
    assert!(
        f.exists(),
        "nothing should be removed when the run is rejected up front"
    );
}

#[test]
fn json_summary_is_one_object_with_exact_counters_and_stats() {
    let dir = tempfile::tempdir().unwrap();
    let tree = dir.path().join("tree");
    std::fs::create_dir_all(tree.join("sub")).unwrap();
    std::fs::write(tree.join("a"), "aaa").unwrap();
    std::fs::write(tree.join("sub").join("b"), "bbbb").unwrap();
    let output = rrm()
        .args(["--summary", "--output-format", "json"])
        .arg(&tree)
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let summary: serde_json::Value = serde_json::from_str(stdout.trim_end()).unwrap();
    assert_eq!(summary["files_removed"], 2);
    assert_eq!(summary["directories_removed"], 2);
    assert_eq!(summary["bytes_removed"], 7);
    for key in [
        "cpu_time_user_ms",
        "cpu_time_kernel_ms",
        "peak_rss_bytes",
        "voluntary_context_switches",
        "involuntary_context_switches",
        "minor_page_faults",
        "major_page_faults",
    ] {
        assert!(summary[key].is_u64(), "missing {key}: {summary}");
    }
    assert!(summary["walltime_ms"].is_u64(), "{summary}");
    assert!(!tree.exists());
    // text stays the default
    std::fs::create_dir(&tree).unwrap();
    let text = rrm().arg("--summary").arg(&tree).output().unwrap();
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("directories removed: 1"), "{text}");
    assert!(text.contains("page faults : "), "{text}");
}

#[test]
fn dial9_trace_writes_per_process_trace_directory() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path().join("tree");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("a.txt"), b"hello").unwrap();
    let traces = tempfile::tempdir().unwrap();
    let prefix = traces.path().join("rrm-d9");
    let out = rrm()
        .args([
            "--dial9-trace",
            prefix.to_str().unwrap(),
            "--dial9-trace-scope=tokio",
        ])
        .arg(&root)
        .assert()
        .success();
    assert!(!root.exists());
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains("Dial9 trace will be written to:"),
        "expected dial9 notice in rrm stdout: {stdout}"
    );
    let dirs: Vec<_> = std::fs::read_dir(traces.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect();
    assert_eq!(dirs.len(), 1, "expected one dial9 dir: {dirs:?}");
    let segments: Vec<_> = std::fs::read_dir(&dirs[0])
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("bin"))
                || path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.ends_with(".bin.gz"))
        })
        .collect();
    assert!(
        !segments.is_empty(),
        "expected sealed dial9 segment in {}",
        dirs[0].display()
    );
}
