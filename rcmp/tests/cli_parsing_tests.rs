//! CLI Argument Parsing Compatibility Tests for rcmp
//!
//! These tests verify that command-line arguments are parsed correctly and maintain
//! Backward compatibility. The focus is on ensuring that argument values, aliases, and formats continue to work as expected across versions.

use assert_cmd::Command;
use predicates::prelude::PredicateBooleanExt;

#[test]
fn parses_finite_and_unlimited_max_files_in_flight_before_help() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--max-files-in-flight=1", "--help"])
        .assert()
        .success();
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--max-files-in-flight=unlimited", "--help"])
        .assert()
        .success();
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--max-files-in-flight=0", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("at least 1"));
}

#[test]
fn test_help_runs() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .arg("--help")
        .assert()
        .success();
}

#[test]
fn test_version_runs() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .arg("--version")
        .assert()
        .success();
}

// ============================================================================
// ProgressType Argument Parsing Tests
// ============================================================================

#[test]
fn test_progress_type_auto_lowercase() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "auto", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_auto_capitalized() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "Auto", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_progress_bar_pascal_case() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "ProgressBar", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_progress_bar_kebab_case() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "progress-bar", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_text_updates_pascal_case() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "TextUpdates", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_text_updates_kebab_case() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "text-updates", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_type_invalid_value() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-type", "invalid-value", "--help"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid value 'invalid-value'"));
}

// ============================================================================
// Boolean Flag Tests
// ============================================================================

#[test]
fn test_fail_early_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--fail-early", "--help"])
        .assert()
        .success();
}

#[test]
fn test_fail_early_short_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["-e", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress", "--help"])
        .assert()
        .success();
}

#[test]
fn test_summary_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--summary", "--help"])
        .assert()
        .success();
}

#[test]
fn test_quiet_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--quiet", "--help"])
        .assert()
        .success();
}

#[test]
fn test_quiet_short_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["-q", "--help"])
        .assert()
        .success();
}

#[test]
fn test_verbose_single() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["-v", "--help"])
        .assert()
        .success();
}

#[test]
fn test_verbose_double() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["-vv", "--help"])
        .assert()
        .success();
}

#[test]
fn test_verbose_triple() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["-vvv", "--help"])
        .assert()
        .success();
}

#[test]
fn test_max_workers_numeric() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--max-workers", "4", "--help"])
        .assert()
        .success();
}

#[test]
fn test_progress_delay_duration() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--progress-delay", "500ms", "--help"])
        .assert()
        .success();
}

// ============================================================================
// rcmp-specific Flags
// ============================================================================

#[test]
fn test_exit_early_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--exit-early", "--help"])
        .assert()
        .success();
}

#[test]
fn test_compare_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--compare", "f:size,mtime", "--help"])
        .assert()
        .success();
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir(&b).unwrap();
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--compare", "f:content l:content"])
        .args([&a, &b])
        .assert()
        .success();
}

#[test]
fn test_metadata_compare_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--metadata-compare", "f:size,mtime", "--help"])
        .assert()
        .success();
}

#[test]
fn test_compare_and_metadata_compare_conflict() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args([
            "--compare",
            "f:content",
            "--metadata-compare",
            "f:size",
            "/tmp/a",
            "/tmp/b",
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
}

#[test]
fn test_compare_rejects_dir_and_other_content() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir(&b).unwrap();
    for spec in ["d:content", "o:content"] {
        Command::cargo_bin("rcmp")
            .unwrap()
            .args(["--compare", spec])
            .args([&a, &b])
            .assert()
            .code(2)
            .stdout(predicates::str::contains("content"));
    }
}

#[test]
fn test_metadata_compare_deprecation_warning_and_quiet_suppression() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir(&b).unwrap();
    std::fs::write(a.join("f.txt"), "hello").unwrap();
    std::fs::write(b.join("f.txt"), "world").unwrap();
    // --compare emits no deprecation warning
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--compare", "f:size", "--summary"])
        .args([&a, &b])
        .assert()
        .success()
        .stderr(predicates::str::contains("--metadata-compare").not());
    // --metadata-compare warns on stderr while keeping stdout valid JSON
    let output = Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--metadata-compare", "f:size", "--summary"])
        .args([&a, &b])
        .assert()
        .success()
        .stderr(predicates::str::contains(
            "WARNING: --metadata-compare is deprecated; use --compare instead",
        ))
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output).unwrap();
    let summary: serde_json::Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(summary["mismatch"]["file"]["same"], 1);
    // --quiet suppresses the deprecation warning
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--metadata-compare", "f:size", "--quiet"])
        .args([&a, &b])
        .assert()
        .success()
        .stderr(predicates::str::contains("--metadata-compare").not());
}

#[test]
fn test_expand_missing_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--expand-missing", "--help"])
        .assert()
        .success();
}

#[test]
fn test_is_subset_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--is-subset", "--help"])
        .assert()
        .success();
}

#[test]
fn test_log_flag() {
    Command::cargo_bin("rcmp")
        .unwrap()
        .args(["--log", "/tmp/test.log", "--help"])
        .assert()
        .success();
}
