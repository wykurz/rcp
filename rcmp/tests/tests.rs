//! Integration tests for the `rcmp` CLI binary.

use assert_cmd::Command;
use predicates::prelude::*;
use tempfile::tempdir;

#[test]
fn check_rcmp_help() {
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg("--help").assert().success();
}

#[test]
fn outputs_differences_to_stdout_by_default() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    // create file only in src so dst is missing it
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg(&src)
        .arg(&dst)
        .assert()
        .code(1) // differences found
        .stdout(predicate::str::contains("\"result\":\"dst_missing\""));
}

#[tokio::test]
async fn exit_early_stops_scheduling_after_a_child_differs() -> anyhow::Result<()> {
    const FILES: usize = 32;
    let src = tempdir()?;
    let dst = tempdir()?;
    for (dir, size) in [(&src, 1), (&dst, 2)] {
        let mut config = common::filegen::FileGenConfig::new(dir.path(), vec![], FILES, size);
        config.writebuf = size;
        common::filegen::filegen(common::get_progress(), &config).await?;
    }
    // one leaf permit and one worker let completed children report while the parent is still scanning
    let result = Command::cargo_bin("rcmp")?
        .args([
            "--exit-early",
            "--max-files-in-flight=1",
            "--max-workers=1",
            "--metadata-compare=f:size",
            "--summary",
        ])
        .args([src.path(), dst.path()])
        .assert()
        .code(1);
    let rows = serde_json::Deserializer::from_slice(&result.get_output().stdout)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()?;
    let (summary, mismatches) = rows.split_last().expect("expected a comparison summary");
    let count = mismatches.len();
    assert!(
        (1..FILES).contains(&count),
        "compared {count} of {FILES} files"
    );
    for mismatch in mismatches {
        assert_eq!(mismatch["result"], "different", "{mismatch}");
    }
    assert_eq!(summary["mismatch"]["file"]["different"], count);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    assert_eq!(summary["src_bytes"], count);
    assert_eq!(summary["dst_bytes"], 2 * count);
    Ok(())
}

#[tokio::test]
async fn exit_early_stops_scanning_destination_only_entries() -> anyhow::Result<()> {
    const FILES: usize = 8;
    let src = tempdir()?;
    let dst = tempdir()?;
    let config = common::filegen::FileGenConfig::new(dst.path(), vec![], FILES, 0);
    common::filegen::filegen(common::get_progress(), &config).await?;
    let result = Command::cargo_bin("rcmp")?
        .args(["--exit-early", "--metadata-compare=f:size", "--no-check"])
        .args([src.path(), dst.path()])
        .assert()
        .success()
        .stdout(predicate::str::contains("\"result\":\"src_missing\""));
    let stdout = std::str::from_utf8(&result.get_output().stdout)?;
    let count = stdout.lines().count();
    assert!(
        (1..FILES).contains(&count),
        "reported {count} of {FILES} files"
    );
    Ok(())
}

#[test]
fn quiet_suppresses_stdout_output() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    // create file only in src so dst is missing it
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg("--quiet")
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(1) // differences found
        .stdout(predicate::str::is_empty());
}

#[test]
fn log_writes_to_file_not_stdout() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let log = dir.path().join("compare.log");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    // create file only in src so dst is missing it
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg("--log")
        .arg(&log)
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(1) // differences found
        .stdout(predicate::str::is_empty());
    // verify log file contains the difference in JSON format
    let log_content = std::fs::read_to_string(&log).unwrap();
    assert!(log_content.contains("\"result\":\"dst_missing\""));
}

#[test]
fn keeps_logged_mismatches_when_a_child_comparison_fails() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(dir.path().join("dst"))?;
    std::fs::write(src.join("ok"), "")?;
    std::fs::write(src.join("too-long"), "")?;
    // leave room for dst/ok while dst/too-long exceeds Linux's 4096-byte path limit
    let dst = format!("{}dst", "./".repeat(2044));
    Command::cargo_bin("rcmp")?
        .current_dir(dir.path())
        .args([
            "--metadata-compare=f:size",
            "--log=compare.log",
            "src",
            &dst,
        ])
        .assert()
        .code(2)
        .stdout(predicate::str::contains("dst/too-long"));
    let log = std::fs::read(dir.path().join("compare.log"))?;
    let record: serde_json::Value =
        serde_json::from_slice(&log).expect("expected the completed mismatch record in the log");
    assert_eq!(record["result"], "dst_missing");
    assert_eq!(record["src"], "src/ok");
    Ok(())
}

#[test]
fn text_output_format_produces_legacy_output() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    // create file only in src so dst is missing it
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg("--output-format")
        .arg("text")
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(1) // differences found
        .stdout(predicate::str::contains("[DstMissing]"));
}

#[test]
fn text_log_writes_legacy_format_to_file() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let log = dir.path().join("compare.log");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    cmd.arg("--output-format")
        .arg("text")
        .arg("--log")
        .arg(&log)
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(1)
        .stdout(predicate::str::is_empty());
    let log_content = std::fs::read_to_string(&log).unwrap();
    assert!(log_content.contains("[DstMissing]"));
}

#[test]
fn json_summary_is_valid_json_without_trailing_text() {
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    std::fs::write(src.join("file.txt"), "hello").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    let output = cmd.arg("--summary").arg(&src).arg(&dst).output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "expected exit code 1 (differences found)"
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    // last line should be the summary JSON, and every line should be valid JSON
    for line in &lines {
        assert!(
            serde_json::from_str::<serde_json::Value>(line).is_ok(),
            "not valid JSON: {line}"
        );
    }
    // summary line should contain runtime stats
    let summary: serde_json::Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    assert!(summary.get("walltime_ms").is_some());
    assert!(summary.get("src_bytes").is_some());
    assert!(summary.get("mismatch").is_some());
    // every figure the text summary prints is in the JSON too, as an exact number
    for key in [
        "cpu_time_user_ms",
        "cpu_time_kernel_ms",
        "peak_rss_bytes",
        "voluntary_context_switches",
        "involuntary_context_switches",
        "minor_page_faults",
        "major_page_faults",
    ] {
        assert!(
            summary.get(key).is_some_and(serde_json::Value::is_u64),
            "missing or non-numeric {key}: {summary}"
        );
    }
    assert!(summary["minor_page_faults"].as_u64().unwrap() > 0);
    // the object has had this shape since rcmp printed JSON: nothing else is in it
    let mut keys: Vec<&str> = summary
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "cpu_time_kernel_ms",
            "cpu_time_user_ms",
            "dst_bytes",
            "involuntary_context_switches",
            "major_page_faults",
            "minor_page_faults",
            "mismatch",
            "peak_rss_bytes",
            "skipped",
            "src_bytes",
            "voluntary_context_switches",
            "walltime_ms",
        ]
    );
    assert_eq!(summary["mismatch"]["file"]["dst_missing"], 1);
}

#[test]
fn json_mismatch_output_handles_non_utf8_paths() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let dir = tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    // create a file with a non-UTF-8 byte in its name
    let bad_name = OsStr::from_bytes(b"bad\xffname.txt");
    std::fs::write(src.join(bad_name), "data").unwrap();
    let mut cmd = Command::cargo_bin("rcmp").unwrap();
    let output = cmd.arg(&src).arg(&dst).output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "expected exit code 1 (differences found)"
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    // the output should contain the escaped byte, not the replacement character
    assert!(
        stdout.contains("\\xff"),
        "expected \\xff escape in output, got: {stdout}"
    );
    assert!(
        !stdout.contains('\u{FFFD}'),
        "should not contain replacement character"
    );
    // should be valid JSON
    for line in stdout.lines() {
        assert!(
            serde_json::from_str::<serde_json::Value>(line).is_ok(),
            "not valid JSON: {line}"
        );
    }
}

#[test]
fn is_subset_passes_when_dst_has_extra_entries_and_changed_dir_mtime() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir_all(src.join("sub"))?;
    std::fs::create_dir_all(dst.join("sub"))?;
    let src_file = src.join("sub").join("a.txt");
    let dst_file = dst.join("sub").join("a.txt");
    std::fs::write(&src_file, "hello")?;
    std::fs::write(&dst_file, "hello")?;
    let shared_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    filetime::set_file_mtime(&src_file, shared_mtime)?;
    filetime::set_file_mtime(&dst_file, shared_mtime)?;
    // backdate src dirs and add extra files + extra dir in dst so dst dir mtimes differ
    let old_dir_mtime = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    filetime::set_file_mtime(&src, old_dir_mtime)?;
    filetime::set_file_mtime(src.join("sub"), old_dir_mtime)?;
    std::fs::write(dst.join("extra_root.txt"), "extra root content")?;
    std::fs::write(dst.join("sub").join("extra_sub.txt"), "extra sub content")?;
    std::fs::create_dir(dst.join("extra_dir"))?;
    std::fs::write(dst.join("extra_dir").join("nested.txt"), "nested")?;
    // default two-way comparison flags extra entries and dir mtime differences
    Command::cargo_bin("rcmp")?
        .args([&src, &dst])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("\"result\":\"src_missing\""));
    // --is-subset ignores extra dst entries and skips directory metadata by default
    let output = Command::cargo_bin("rcmp")?
        .args(["--is-subset", "--summary"])
        .args([&src, &dst])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 1, "expected only summary JSON line: {stdout}");
    let summary: serde_json::Value = serde_json::from_str(lines[0])?;
    assert_eq!(summary["mismatch"]["file"]["same"], 1);
    assert_eq!(summary["mismatch"]["dir"]["same"], 2);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    assert_eq!(summary["mismatch"]["dir"]["src_missing"], 0);
    assert_eq!(summary["mismatch"]["file"]["dst_missing"], 0);
    assert_eq!(summary["mismatch"]["dir"]["different"], 0);
    assert_eq!(summary["src_bytes"], 5);
    assert_eq!(summary["dst_bytes"], 5);
    Ok(())
}

#[test]
fn is_subset_respects_explicit_metadata_compare_override() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir_all(src.join("sub"))?;
    std::fs::create_dir_all(dst.join("sub"))?;
    let src_file = src.join("sub").join("a.txt");
    let dst_file = dst.join("sub").join("a.txt");
    std::fs::write(&src_file, "hello")?;
    std::fs::write(&dst_file, "hello")?;
    let shared_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    filetime::set_file_mtime(&src_file, shared_mtime)?;
    filetime::set_file_mtime(&dst_file, shared_mtime)?;
    // make dst/sub mtime differ from src/sub (keep root mtimes identical for exact counts)
    let old_dir_mtime = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    filetime::set_file_mtime(src.join("sub"), old_dir_mtime)?;
    std::fs::write(dst.join("sub").join("extra.txt"), "extra")?;
    filetime::set_file_mtime(&src, shared_mtime)?;
    filetime::set_file_mtime(&dst, shared_mtime)?;
    // overriding --metadata-compare re-enables directory mtime checks while still ignoring src_missing
    let output = Command::cargo_bin("rcmp")?
        .args([
            "--is-subset",
            "--metadata-compare",
            "f:mtime,size d:mtime l:mtime",
            "--summary",
        ])
        .args([&src, &dst])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("\"result\":\"different\""))
        .stdout(predicate::str::contains("\"src_type\":\"dir\""))
        .stdout(predicate::str::contains("\"result\":\"src_missing\"").not())
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let summary: serde_json::Value = serde_json::from_str(stdout.lines().last().unwrap())?;
    assert_eq!(summary["mismatch"]["dir"]["different"], 1);
    assert_eq!(summary["mismatch"]["dir"]["same"], 1);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    assert_eq!(summary["mismatch"]["file"]["same"], 1);
    Ok(())
}

#[test]
fn is_subset_checks_symlink_mtime_by_default() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    let src_link = src.join("link");
    let dst_link = dst.join("link");
    std::os::unix::fs::symlink("target", &src_link)?;
    std::os::unix::fs::symlink("target", &dst_link)?;
    let shared_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    filetime::set_symlink_file_times(&src_link, shared_mtime, shared_mtime)?;
    filetime::set_symlink_file_times(&dst_link, shared_mtime, shared_mtime)?;
    // extra file in dst changes dst dir mtime, which --is-subset skips by default
    std::fs::write(dst.join("extra.txt"), "extra")?;
    let old_dir_mtime = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    filetime::set_file_mtime(&src, old_dir_mtime)?;
    Command::cargo_bin("rcmp")?
        .args(["--is-subset"])
        .args([&src, &dst])
        .assert()
        .success();
    // changing the symlink's mtime must still fail under default --is-subset (l:mtime)
    let newer_mtime = filetime::FileTime::from_unix_time(1_700_000_100, 0);
    filetime::set_symlink_file_times(&dst_link, newer_mtime, newer_mtime)?;
    let output = Command::cargo_bin("rcmp")?
        .args(["--is-subset", "--summary"])
        .args([&src, &dst])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("\"src_type\":\"symlink\""))
        .stdout(predicate::str::contains("\"result\":\"different\""))
        .stdout(predicate::str::contains("\"result\":\"src_missing\"").not())
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let summary: serde_json::Value = serde_json::from_str(stdout.lines().last().unwrap())?;
    assert_eq!(summary["mismatch"]["symlink"]["different"], 1);
    assert_eq!(summary["mismatch"]["dir"]["different"], 0);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    Ok(())
}

#[tokio::test]
async fn is_subset_exit_early_stops_on_src_mismatch_and_ignores_dst_extras() -> anyhow::Result<()> {
    const FILES: usize = 32;
    let src = tempdir()?;
    let dst = tempdir()?;
    for (dir, size) in [(&src, 1), (&dst, 2)] {
        let mut config = common::filegen::FileGenConfig::new(dir.path(), vec![], FILES, size);
        config.writebuf = size;
        common::filegen::filegen(common::get_progress(), &config).await?;
    }
    // extra files in dst must never be reported
    for idx in 0..8 {
        std::fs::write(dst.path().join(format!("extra_{idx}.txt")), "extra")?;
    }
    let result = Command::cargo_bin("rcmp")?
        .args([
            "--is-subset",
            "--exit-early",
            "--max-files-in-flight=1",
            "--max-workers=1",
            "--metadata-compare=f:size",
            "--summary",
        ])
        .args([src.path(), dst.path()])
        .assert()
        .code(1);
    let rows = serde_json::Deserializer::from_slice(&result.get_output().stdout)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()?;
    let (summary, mismatches) = rows.split_last().expect("expected a comparison summary");
    let count = mismatches.len();
    assert!(
        (1..FILES).contains(&count),
        "compared {count} of {FILES} files"
    );
    for mismatch in mismatches {
        assert_eq!(mismatch["result"], "different", "{mismatch}");
    }
    assert_eq!(summary["mismatch"]["file"]["different"], count);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    Ok(())
}

#[test]
fn is_subset_fails_on_missing_modified_or_type_mismatched_src_entries() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir_all(src.join("dir_as_file"))?;
    std::fs::create_dir(&dst)?;
    // missing in dst
    std::fs::write(src.join("missing.txt"), "abc")?;
    // modified in dst
    std::fs::write(src.join("changed.txt"), "abc")?;
    std::fs::write(dst.join("changed.txt"), "abcd")?;
    // directory in src replaced by regular file in dst
    std::fs::write(dst.join("dir_as_file"), "not a dir")?;
    // extra file in dst should not be reported
    std::fs::write(dst.join("extra.txt"), "extra")?;
    let output = Command::cargo_bin("rcmp")?
        .args(["--is-subset", "--summary"])
        .args([&src, &dst])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("\"result\":\"dst_missing\""))
        .stdout(predicate::str::contains("\"result\":\"different\""))
        .stdout(predicate::str::contains("\"result\":\"src_missing\"").not())
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let summary: serde_json::Value = serde_json::from_str(stdout.lines().last().unwrap())?;
    assert_eq!(summary["mismatch"]["file"]["dst_missing"], 1);
    assert_eq!(summary["mismatch"]["file"]["different"], 1);
    assert_eq!(summary["mismatch"]["dir"]["different"], 1);
    assert_eq!(summary["mismatch"]["file"]["src_missing"], 0);
    Ok(())
}

#[test]
fn compare_file_content_detects_byte_diffs_and_ignores_mtime() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    // 1. identical multi-chunk (> 64 KiB) content with different mtime -> Same
    let payload: Vec<u8> = (0u32..(150 * 1024)).map(|i| (i % 251) as u8).collect();
    std::fs::write(src.join("same.bin"), &payload)?;
    std::fs::write(dst.join("same.bin"), &payload)?;
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    filetime::set_file_mtime(src.join("same.bin"), old)?;
    filetime::set_file_mtime(dst.join("same.bin"), new)?;
    // 2. 0-byte files with different mtimes -> Same
    std::fs::write(src.join("empty.bin"), b"")?;
    std::fs::write(dst.join("empty.bin"), b"")?;
    filetime::set_file_mtime(src.join("empty.bin"), old)?;
    filetime::set_file_mtime(dst.join("empty.bin"), new)?;
    // 3. same-inode hard link -> Same
    std::fs::write(src.join("hardlink.bin"), b"shared inode bytes")?;
    std::fs::hard_link(src.join("hardlink.bin"), dst.join("hardlink.bin"))?;
    // 4. same size + same mtime + single-byte diff at start, middle (>64 KiB), and end -> Different
    for (name, offset) in [
        ("diff_first.bin", 0usize),
        ("diff_mid.bin", 70 * 1024),
        ("diff_last.bin", payload.len() - 1),
    ] {
        let mut modified = payload.clone();
        modified[offset] ^= 0xff;
        std::fs::write(src.join(name), &payload)?;
        std::fs::write(dst.join(name), &modified)?;
        filetime::set_file_mtime(src.join(name), new)?;
        filetime::set_file_mtime(dst.join(name), new)?;
    }
    // 5. different size -> Different (short-circuited)
    std::fs::write(src.join("diff_size.bin"), b"short")?;
    std::fs::write(dst.join("diff_size.bin"), b"longer")?;
    let output = Command::cargo_bin("rcmp")?
        .args(["--compare=f:content", "--summary"])
        .args([&src, &dst])
        .assert()
        .code(1)
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let rows: Vec<serde_json::Value> = stdout
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let (summary, diffs) = rows.split_last().expect("expected summary line");
    assert_eq!(summary["mismatch"]["file"]["same"], 3);
    assert_eq!(summary["mismatch"]["file"]["different"], 4);
    assert_eq!(diffs.len(), 4);
    for diff in diffs {
        assert_eq!(diff["result"], "different");
    }
    Ok(())
}

#[test]
fn compare_file_mode_and_content_checks_both() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("a.bin"), b"identical")?;
    std::fs::write(dst.join("a.bin"), b"identical")?;
    std::fs::set_permissions(src.join("a.bin"), std::fs::Permissions::from_mode(0o644))?;
    std::fs::set_permissions(dst.join("a.bin"), std::fs::Permissions::from_mode(0o600))?;
    // content-only says Same
    Command::cargo_bin("rcmp")?
        .args(["--compare=f:content"])
        .args([&src, &dst])
        .assert()
        .success();
    // mode,content says Different
    Command::cargo_bin("rcmp")?
        .args(["--compare=f:mode,content"])
        .args([&src, &dst])
        .assert()
        .code(1)
        .stdout(predicate::str::contains("\"result\":\"different\""));
    Ok(())
}

#[test]
fn compare_symlink_content_checks_raw_target_without_dereferencing() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let targets = dir.path().join("targets");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::create_dir(&targets)?;
    let t1 = targets.join("t1.txt");
    let t2 = targets.join("t2.txt");
    std::fs::write(&t1, b"same file bytes")?;
    std::fs::write(&t2, b"same file bytes")?;
    // dangling symlinks with identical targets -> Same
    std::os::unix::fs::symlink("nonexistent/target", src.join("dangling"))?;
    std::os::unix::fs::symlink("nonexistent/target", dst.join("dangling"))?;
    // symlinks to two files with identical bytes but different link paths -> Different
    std::os::unix::fs::symlink(&t1, src.join("pointing"))?;
    std::os::unix::fs::symlink(&t2, dst.join("pointing"))?;
    // raw target strings that normalize identically under Path::eq (`target` vs `target/`,
    // `a/b` vs `a//b`) must still report Different because symlink target bytes differ
    std::os::unix::fs::symlink("target", src.join("trailing_slash"))?;
    std::os::unix::fs::symlink("target/", dst.join("trailing_slash"))?;
    std::os::unix::fs::symlink("a/b", src.join("double_slash"))?;
    std::os::unix::fs::symlink("a//b", dst.join("double_slash"))?;
    let output = Command::cargo_bin("rcmp")?
        .args(["--compare=l:content", "--summary"])
        .args([&src, &dst])
        .assert()
        .code(1)
        .get_output()
        .stdout
        .clone();
    let stdout = std::str::from_utf8(&output)?;
    let rows: Vec<serde_json::Value> = stdout
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let (summary, diffs) = rows.split_last().expect("expected summary line");
    assert_eq!(summary["mismatch"]["symlink"]["same"], 1);
    assert_eq!(summary["mismatch"]["symlink"]["different"], 3);
    assert_eq!(diffs.len(), 3);
    let diff_names: std::collections::BTreeSet<_> = diffs
        .iter()
        .map(|d| {
            std::path::Path::new(d["src"].as_str().unwrap())
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        diff_names,
        ["double_slash", "pointing", "trailing_slash"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    );
    Ok(())
}

#[test]
fn compare_file_content_unreadable_file_reports_error_exit_code_2() -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    let src_file = src.join("secret.bin");
    let dst_file = dst.join("secret.bin");
    std::fs::write(&src_file, b"secret")?;
    std::fs::write(&dst_file, b"secret")?;
    std::fs::set_permissions(&dst_file, std::fs::Permissions::from_mode(0o000))?;
    // if root or capabilities bypass permissions (e.g. CAP_DAC_OVERRIDE in a container), skip
    if std::fs::File::open(&dst_file).is_ok() {
        std::fs::set_permissions(&dst_file, std::fs::Permissions::from_mode(0o644))?;
        return Ok(());
    }
    let assert = Command::cargo_bin("rcmp")?
        .args(["--compare=f:content"])
        .args([&src, &dst])
        .assert();
    std::fs::set_permissions(&dst_file, std::fs::Permissions::from_mode(0o644))?;
    assert.code(2);
    Ok(())
}

#[test]
fn compare_file_content_respects_iops_throttle() -> anyhow::Result<()> {
    let dir = tempdir()?;
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    let payload = vec![0x5Au8; 100 * 1024];
    for idx in 0..4 {
        let name = format!("file_{idx}.bin");
        std::fs::write(src.join(&name), &payload)?;
        std::fs::write(dst.join(&name), &payload)?;
        filetime::set_file_mtime(src.join(&name), new)?;
        filetime::set_file_mtime(dst.join(&name), old)?;
    }
    // 4 files × 100 KiB / 1024 B = 400 tokens; at 1000 IOPS (100 tokens/100ms, initial 100),
    // acquiring all 400 tokens requires at least 3 replenish intervals (~300ms).
    let start = std::time::Instant::now();
    let output = Command::cargo_bin("rcmp")?
        .args([
            "--compare=f:content",
            "--chunk-size=1024",
            "--iops-throttle=1000",
            "--summary",
        ])
        .args([&src, &dst])
        .output()?;
    let elapsed = start.elapsed();
    assert!(
        output.status.success(),
        "rcmp --compare=f:content --iops-throttle failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(summary["mismatch"]["file"]["same"], 4);
    assert!(
        elapsed >= std::time::Duration::from_millis(250),
        "expected content comparison to wait on --iops-throttle (>= 250ms), finished in {elapsed:?}"
    );
    Ok(())
}
