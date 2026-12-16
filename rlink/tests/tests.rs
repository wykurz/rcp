//! Integration tests for the `rlink` CLI binary.

use std::os::unix::fs::{MetadataExt, PermissionsExt};

const RETRY: &str = "To update differing destination files, rerun the same command with ";

#[test]
fn check_rlink_help() {
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.arg("--help").assert().success();
}

fn setup_test_env() -> (tempfile::TempDir, tempfile::TempDir, tempfile::TempDir) {
    let src_dir = tempfile::tempdir().unwrap();
    let dst_dir = tempfile::tempdir().unwrap();
    let update_dir = tempfile::tempdir().unwrap();
    (src_dir, dst_dir, update_dir)
}

fn create_test_file(path: &std::path::Path, content: &str, mode: u32) {
    std::fs::write(path, content).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// copy src file times (atime/mtime) to dst
fn copy_file_times(src: &std::path::Path, dst: &std::path::Path) {
    let src_meta = std::fs::metadata(src).unwrap();
    let times = std::fs::FileTimes::new()
        .set_accessed(src_meta.accessed().unwrap())
        .set_modified(src_meta.modified().unwrap());
    let dst_file = std::fs::File::options().write(true).open(dst).unwrap();
    dst_file.set_times(times).unwrap();
}

fn get_file_mode(path: &std::path::Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

fn get_file_content(path: &std::path::Path) -> String {
    std::fs::read_to_string(path).unwrap()
}

fn are_files_hardlinked(path1: &std::path::Path, path2: &std::path::Path) -> bool {
    let meta1 = std::fs::metadata(path1).unwrap();
    let meta2 = std::fs::metadata(path2).unwrap();
    meta1.ino() == meta2.ino() && meta1.dev() == meta2.dev()
}

#[test]
fn test_basic_hardlink() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "test content", 0o644);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success();

    assert!(dst_file.exists());
    assert!(are_files_hardlinked(&src_file, &dst_file));
    assert_eq!(get_file_content(&dst_file), "test content");
}

#[test]
fn test_hardlink_directory() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_subdir = src_dir.path().join("subdir");
    std::fs::create_dir(&src_subdir).unwrap();

    let src_file1 = src_subdir.join("file1.txt");
    let src_file2 = src_subdir.join("file2.txt");

    create_test_file(&src_file1, "content1", 0o644);
    create_test_file(&src_file2, "content2", 0o755);

    let dst_subdir = dst_dir.path().join("subdir");

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
        .assert()
        .success();

    let dst_file1 = dst_subdir.join("file1.txt");
    let dst_file2 = dst_subdir.join("file2.txt");

    assert!(are_files_hardlinked(&src_file1, &dst_file1));
    assert!(are_files_hardlinked(&src_file2, &dst_file2));
    assert_eq!(get_file_content(&dst_file1), "content1");
    assert_eq!(get_file_content(&dst_file2), "content2");
}

#[test]
fn test_update_copy_modified_file() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let update_file = update_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "original content", 0o644);
    create_test_file(&update_file, "updated content", 0o644);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update-compare", // don't compare time to avoid false positives
        "size",
        "--update",
        update_file.to_str().unwrap(),
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert_eq!(get_file_content(&dst_file), "updated content");
    assert!(!are_files_hardlinked(&src_file, &dst_file));
}

#[test]
fn test_update_hardlink_unchanged_file() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let update_file = update_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "same content", 0o644);
    create_test_file(&update_file, "same content", 0o644);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update-compare", // don't compare time to avoid false positives
        "size",
        "--update",
        update_file.to_str().unwrap(),
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert_eq!(get_file_content(&dst_file), "same content");
    assert!(are_files_hardlinked(&src_file, &dst_file));
}

#[test]
fn test_update_exclusive_mode() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();

    let src_file1 = src_dir.path().join("file1.txt");
    let src_file2 = src_dir.path().join("file2.txt");
    let update_file1 = update_dir.path().join("file1.txt");

    create_test_file(&src_file1, "content1", 0o644);
    create_test_file(&src_file2, "content2", 0o644);
    create_test_file(&update_file1, "updated content1", 0o644);

    let src_subdir = src_dir.path().join("subdir");
    std::fs::create_dir(&src_subdir).unwrap();
    std::fs::write(src_subdir.join("file1.txt"), "content1").unwrap();
    std::fs::write(src_subdir.join("file2.txt"), "content2").unwrap();

    let update_subdir = update_dir.path().join("subdir");
    std::fs::create_dir(&update_subdir).unwrap();
    std::fs::write(update_subdir.join("file1.txt"), "updated content1").unwrap();

    let dst_subdir = dst_dir.path().join("subdir");

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update",
        update_dir.path().to_str().unwrap(),
        "--update-exclusive",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert!(dst_subdir.join("file1.txt").exists());
    assert!(!dst_subdir.join("file2.txt").exists());
    assert_eq!(
        get_file_content(&dst_subdir.join("file1.txt")),
        "updated content1"
    );
}

#[test]
fn test_overwrite_behavior() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    // use different sizes so the default size,mtime comparison must replace the destination
    create_test_file(&src_file, "new content with a different size", 0o644);
    create_test_file(&dst_file, "old content", 0o644);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--overwrite",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert!(are_files_hardlinked(&src_file, &dst_file));
    assert_eq!(
        get_file_content(&dst_file),
        "new content with a different size"
    );
}

#[test]
fn test_overwrite_fail_without_flag() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "new content", 0o644);
    create_test_file(&dst_file, "old content", 0o644);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .failure()
        .stdout(predicates::str::contains("already exists"))
        .stdout(predicates::str::contains(RETRY).count(0));
}

/// Runs rlink on a tree with two files and a directory that cannot be read: the two files are
/// linked, and the run fails.
fn failed_link(options: &[&str]) -> std::process::Output {
    let (src_dir, dst_dir, _) = setup_test_env();
    let tree = src_dir.path().join("tree");
    let closed = tree.join("closed");
    std::fs::create_dir_all(&closed).unwrap();
    create_test_file(&tree.join("a"), "aaa", 0o644);
    create_test_file(&tree.join("b"), "bbbb", 0o644);
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
    // whether an error is printed with a backtrace is the environment's choice, and a CI runner
    // makes another than a developer's shell: none here
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LIB_BACKTRACE")
        .args(options)
        .arg(&tree)
        .arg(dst_dir.path().join("links"))
        .output()
        .unwrap();
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(output.status.code(), Some(1), "{options:?}");
    output
}

#[test]
fn a_failed_link_prints_the_summary_it_was_asked_for_under_quiet() {
    let output = failed_link(&["--quiet", "--summary"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // the summary of what was linked, as a run without --quiet prints it after its error
    assert!(stdout.starts_with("copy:\n-----\n"), "{stdout}");
    assert!(
        stdout.contains("\nlink:\n-----\nhard-links created: 2\n"),
        "{stdout}"
    );
    assert!(stdout.contains("\nwalltime : "), "{stdout}");
    // --quiet hides the error, and nothing else
    assert!(!stdout.contains("rlink encountered errors"), "{stdout}");
    assert!(!stdout.contains(RETRY), "{stdout}");
    assert!(output.stderr.is_empty());
}

#[test]
fn a_failed_link_prints_its_error_and_then_the_summary() {
    let output = failed_link(&["--summary"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.matches(RETRY).count(), 1, "{stdout}");
    assert!(
        stdout.contains(&format!(
            "rlink encountered errors\n{RETRY}--overwrite\n\ncopy:\n-----\n"
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains("\nlink:\n-----\nhard-links created: 2\n"),
        "{stdout}"
    );
}

#[test]
fn retry_hint_keeps_existing_link_options_and_skips_previews() {
    let stdout = String::from_utf8(failed_link(&["--fail-early"]).stdout).unwrap();
    assert!(
        stdout.ends_with(&format!("{RETRY}--overwrite\n")),
        "{stdout}"
    );
    for flag in ["--overwrite", "--delete"] {
        let stdout = String::from_utf8(failed_link(&[flag]).stdout).unwrap();
        assert!(
            stdout.ends_with("Rerun the same command with the current overwrite settings.\n"),
            "{stdout}"
        );
    }
    let stdout = String::from_utf8(failed_link(&["--dry-run=brief"]).stdout).unwrap();
    assert!(!stdout.contains(RETRY), "{stdout}");
}

#[test]
fn suggested_retry_reuses_links_and_repairs_copied_updates() {
    for (extra, expected) in [
        (
            &[][..],
            "--overwrite --overwrite-compare=size,mtime,mode,uid,gid",
        ),
        (
            &[
                "--preserve-settings=none",
                "--update-compare=content",
                "--overwrite",
            ],
            "--overwrite-compare=content",
        ),
        (&["--overwrite-compare=content"], "--overwrite"),
    ] {
        let (src, root, update) = setup_test_env();
        let dst = root.path().join("links");
        let linked = src.path().join("linked");
        let copied = dst.join("copied");
        let closed = src.path().join("closed");
        create_test_file(&linked, "original", 0o644);
        create_test_file(&update.path().join("copied"), "new", 0o644);
        std::fs::create_dir(&closed).unwrap();
        create_test_file(&closed.join("missing"), "late", 0o644);
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let run = |flags: &[&str]| {
            assert_cmd::Command::cargo_bin("rlink")
                .unwrap()
                .arg("--update")
                .arg(update.path())
                .args(extra)
                .args(flags)
                .arg(src.path())
                .arg(&dst)
                .output()
                .unwrap()
        };
        let failed = run(&[]);
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755)).unwrap();
        let stdout = String::from_utf8(failed.stdout).unwrap();
        assert_eq!(failed.status.code(), Some(1), "{stdout}");
        let flags = stdout
            .lines()
            .last()
            .unwrap()
            .strip_prefix(RETRY)
            .unwrap_or_else(|| panic!("{stdout}"));
        assert_eq!(flags, expected);
        assert!(are_files_hardlinked(&linked, &dst.join("linked")));
        if extra.is_empty() {
            // simulate a copy interrupted after setting timestamps but before the final chmod
            std::fs::set_permissions(&copied, std::fs::Permissions::from_mode(0o600)).unwrap();
        } else {
            // an equal-sized file with the original timestamp still needs a content check
            std::fs::write(&copied, "bad").unwrap();
            copy_file_times(&update.path().join("copied"), &copied);
        }
        let mut retry: Vec<_> = flags.split_whitespace().collect();
        retry.push("--summary");
        let retried = run(&retry);
        let stdout = String::from_utf8(retried.stdout).unwrap();
        assert!(retried.status.success(), "{stdout}");
        assert!(stdout.contains("hard links unchanged: 1\n"), "{stdout}");
        assert!(!stdout.contains(RETRY), "{stdout}");
        assert!(are_files_hardlinked(&linked, &dst.join("linked")));
        assert!(are_files_hardlinked(
            &closed.join("missing"),
            &dst.join("closed/missing")
        ));
        assert_eq!(get_file_content(&copied), "new");
        assert_eq!(get_file_mode(&copied), 0o644);
    }
}

#[test]
fn quiet_alone_prints_nothing_for_a_failed_link() {
    let output = failed_link(&["--quiet"]);
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn test_trailing_slash_behavior() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    create_test_file(&src_file, "content", 0o644);

    let dst_path = format!("{}/", dst_dir.path().to_str().unwrap());

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_file.to_str().unwrap(), &dst_path])
        .assert()
        .success();

    let dst_file = dst_dir.path().join("test.txt");
    assert!(are_files_hardlinked(&src_file, &dst_file));
}

#[test]
fn test_update_compare_settings() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let update_file = update_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "same content", 0o644);
    create_test_file(&update_file, "same content", 0o755);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update",
        update_file.to_str().unwrap(),
        "--update-compare",
        "size",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert!(are_files_hardlinked(&src_file, &dst_file));
}

#[test]
fn test_overwrite_compare_settings() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");

    create_test_file(&src_file, "same content", 0o644);
    create_test_file(&dst_file, "same content", 0o755);

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--overwrite",
        "--overwrite-compare",
        "size",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert!(are_files_hardlinked(&src_file, &dst_file));
}

#[test]
fn test_fail_early_flag() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let invalid_src = src_dir.path().join("nonexistent.txt");

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--fail-early",
        invalid_src.to_str().unwrap(),
        dst_dir.path().join("out.txt").to_str().unwrap(),
    ])
    .assert()
    .failure();
}

#[test]
fn test_complex_update_scenario() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();

    let src_subdir = src_dir.path().join("project");
    let update_subdir = update_dir.path().join("project");
    std::fs::create_dir_all(&src_subdir).unwrap();
    std::fs::create_dir_all(&update_subdir).unwrap();

    create_test_file(
        &src_subdir.join("unchanged.txt"),
        "unchanged content",
        0o644,
    );
    create_test_file(&src_subdir.join("modified.txt"), "old content", 0o644);
    create_test_file(&src_subdir.join("deleted.txt"), "deleted content", 0o644);

    create_test_file(
        &update_subdir.join("unchanged.txt"),
        "unchanged content",
        0o644,
    );

    create_test_file(
        &update_subdir.join("modified.txt"),
        "new content of different length",
        0o644,
    );
    create_test_file(&update_subdir.join("added.txt"), "added content", 0o644);

    let dst_subdir = dst_dir.path().join("project");

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update-compare", // don't compare time to avoid false positives
        "size",
        "--update",
        update_subdir.to_str().unwrap(),
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();

    assert!(are_files_hardlinked(
        &src_subdir.join("unchanged.txt"),
        &dst_subdir.join("unchanged.txt")
    ));
    assert!(!are_files_hardlinked(
        &src_subdir.join("modified.txt"),
        &dst_subdir.join("modified.txt")
    ));
    assert_eq!(
        get_file_content(&dst_subdir.join("modified.txt")),
        "new content of different length"
    );
    assert!(are_files_hardlinked(
        &src_subdir.join("deleted.txt"),
        &dst_subdir.join("deleted.txt")
    ));
    assert_eq!(
        get_file_content(&dst_subdir.join("added.txt")),
        "added content"
    );
}

#[test]
fn test_edge_case_empty_directories() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let src_subdir = src_dir.path().join("empty");
    std::fs::create_dir(&src_subdir).unwrap();

    let dst_subdir = dst_dir.path().join("empty");

    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
        .assert()
        .success();

    assert!(dst_subdir.is_dir());
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_edge_case_special_permissions() {
    let (src_dir, dst_dir, _) = setup_test_env();

    let test_cases = [
        (0o4755, "setuid + rwxr-xr-x"),
        (0o2755, "setgid + rwxr-xr-x"),
        (0o1755, "sticky + rwxr-xr-x"),
    ];

    for (mode, description) in test_cases {
        let src_file = src_dir.path().join(format!("test_{mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{mode:o}.txt"));

        create_test_file(&src_file, description, mode);

        let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
        cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
            .assert()
            .success();

        assert!(are_files_hardlinked(&src_file, &dst_file));
        assert_eq!(
            get_file_mode(&dst_file),
            mode,
            "Failed for mode {mode:o} ({description})"
        );
        assert_eq!(get_file_content(&dst_file), description);
    }
}

// ============================================================================
// Preserve Settings Tests
// ============================================================================

#[test]
fn test_default_preserves_metadata() {
    // verify backward compat: rlink without --preserve-settings preserves directory metadata
    let (src_dir, dst_dir, _) = setup_test_env();
    let src_subdir = src_dir.path().join("mydir");
    std::fs::create_dir(&src_subdir).unwrap();
    // use a distinctive mode so the assertion is meaningful
    std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(0o750)).unwrap();
    create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
    let src_meta = std::fs::metadata(&src_subdir).unwrap();
    let dst_subdir = dst_dir.path().join("mydir");
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_subdir.is_dir());
    assert!(are_files_hardlinked(
        &src_subdir.join("file.txt"),
        &dst_subdir.join("file.txt")
    ));
    // verify directory metadata was actually preserved
    let dst_meta = std::fs::metadata(&dst_subdir).unwrap();
    assert_eq!(
        get_file_mode(&dst_subdir),
        get_file_mode(&src_subdir),
        "directory mode not preserved"
    );
    assert_eq!(
        dst_meta.mtime(),
        src_meta.mtime(),
        "directory mtime not preserved"
    );
}

#[test]
fn test_preserve_settings_none_basic_link() {
    let (src_dir, dst_dir, _) = setup_test_env();
    let src_subdir = src_dir.path().join("mydir");
    std::fs::create_dir(&src_subdir).unwrap();
    create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
    let dst_subdir = dst_dir.path().join("mydir");
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--preserve-settings",
        "none",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_subdir.is_dir());
    assert!(are_files_hardlinked(
        &src_subdir.join("file.txt"),
        &dst_subdir.join("file.txt")
    ));
}

#[test]
fn test_update_preserve_none_errors_without_allow_lossy() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let update_file = update_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "content", 0o644);
    create_test_file(&update_file, "content", 0o644);
    // --update with --preserve-settings=none should error because default update_compare
    // includes mtime which is not preserved by "none"
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update",
        update_file.to_str().unwrap(),
        "--preserve-settings",
        "none",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .failure()
    .stdout(predicates::str::contains("--update compares"));
}

#[test]
fn test_update_preserve_none_succeeds_with_allow_lossy() {
    let (src_dir, dst_dir, update_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let update_file = update_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "content", 0o644);
    create_test_file(&update_file, "content", 0o644);
    // default --update-compare is size,mtime — ensure mtimes match so rlink
    // considers the files unchanged and hard-links instead of copying
    copy_file_times(&src_file, &update_file);
    // use default --update-compare (size,mtime) so the mismatch with
    // --preserve-settings=none is real and only --allow-lossy-update saves it
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--update",
        update_file.to_str().unwrap(),
        "--preserve-settings",
        "none",
        "--allow-lossy-update",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(are_files_hardlinked(&src_file, &dst_file));
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_default_preserves_special_bits_on_directories() {
    let test_cases: &[(u32, &str)] = &[
        (0o2755, "setgid"),
        (0o4755, "setuid"),
        (0o1755, "sticky"),
        (0o7755, "setuid+setgid+sticky"),
    ];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir, _) = setup_test_env();
        let src_subdir = src_dir.path().join("dir");
        let dst_subdir = dst_dir.path().join("dir");
        std::fs::create_dir(&src_subdir).unwrap();
        std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(mode)).unwrap();
        create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
        let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
        cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
            .assert()
            .success();
        assert_eq!(
            get_file_mode(&dst_subdir),
            mode,
            "directory special bits not preserved for {description} ({mode:o})"
        );
        assert!(are_files_hardlinked(
            &src_subdir.join("file.txt"),
            &dst_subdir.join("file.txt")
        ));
    }
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_settings_none_strips_special_bits_on_directories() {
    let (src_dir, dst_dir, _) = setup_test_env();
    let src_subdir = src_dir.path().join("dir");
    let dst_subdir = dst_dir.path().join("dir");
    std::fs::create_dir(&src_subdir).unwrap();
    std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(0o2755)).unwrap();
    create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.args([
        "--preserve-settings",
        "none",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(
        get_file_mode(&dst_subdir),
        0o755,
        "directory special bits should be stripped with --preserve-settings=none"
    );
    assert!(are_files_hardlinked(
        &src_subdir.join("file.txt"),
        &dst_subdir.join("file.txt")
    ));
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_settings_dir_7777_preserves_special_bits() {
    let test_cases: &[(u32, &str)] = &[(0o2755, "setgid"), (0o1755, "sticky")];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir, _) = setup_test_env();
        let src_subdir = src_dir.path().join("dir");
        let dst_subdir = dst_dir.path().join("dir");
        std::fs::create_dir(&src_subdir).unwrap();
        std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(mode)).unwrap();
        create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
        let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
        cmd.args([
            "--preserve-settings",
            "d:7777",
            src_subdir.to_str().unwrap(),
            dst_subdir.to_str().unwrap(),
        ])
        .assert()
        .success();
        assert_eq!(
            get_file_mode(&dst_subdir),
            mode,
            "directory special bits not preserved for {description} ({mode:o})"
        );
        assert!(are_files_hardlinked(
            &src_subdir.join("file.txt"),
            &dst_subdir.join("file.txt")
        ));
    }
}

/// Build `<root>/proj/sub/file.txt` plus an empty sibling `<root>/dest`, returning
/// `(root, sub, dest)`. Tests run the tool with cwd set to `sub` via `Command::current_dir`
/// (child-process cwd only — no global state mutation), so a relative `.` resolves to `sub` and
/// `..` to `proj`. `dest` is a sibling of `proj`, so copying `proj` into `dest` never self-copies.
fn setup_dot_operand_tree() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let sub = root.path().join("proj").join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    create_test_file(&sub.join("file.txt"), "hello dot", 0o644);
    let dest = root.path().join("dest");
    std::fs::create_dir(&dest).unwrap();
    (root, sub, dest)
}

#[test]
fn links_dot_and_dotdot_source_operands_into_trailing_slash_dest() {
    // The trailing-slash "copy INTO dir" rule must work for `.`/`..` source operands, deriving the
    // basename from the SAME canonicalization the link operation uses, so `dest/<name>` matches the
    // entry that gets created. cwd is `<root>/proj/sub`, so `.` == sub and `..` == proj.
    let (_root, sub, dest) = setup_dot_operand_tree();
    // (source operand run from cwd `sub`, expected file path created under `dest/`)
    let cases: &[(&str, &str)] = &[
        (".", "sub/file.txt"),
        ("./", "sub/file.txt"),
        ("..", "proj/sub/file.txt"),
        ("../", "proj/sub/file.txt"),
        ("../sub/..", "proj/sub/file.txt"), // embedded `..` canonicalizes to `proj`
        ("../sub/.", "sub/file.txt"),       // trailing `/.` names the dir itself -> `sub`
    ];
    for (src, expected) in cases {
        // fresh dest per case (rlink refuses to clobber an existing destination entry)
        std::fs::remove_dir_all(&dest).unwrap();
        std::fs::create_dir(&dest).unwrap();
        let dst_arg = format!("{}/", dest.to_str().unwrap());
        let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
        cmd.current_dir(&sub)
            .args([*src, dst_arg.as_str()])
            .assert()
            .success();
        let created = dest.join(expected);
        assert!(
            are_files_hardlinked(&sub.join("file.txt"), &created),
            "operand {src:?} should hard-link the source into {created:?}"
        );
    }
}

#[test]
fn dot_source_without_trailing_slash_uses_dest_name_verbatim() {
    // Deterministic contrast: WITHOUT a trailing slash the destination is the final name, so the
    // result is knowable from the slash alone, independent of the source spelling. `rlink . X/named`
    // links the current directory AS `named`.
    let (_root, sub, dest) = setup_dot_operand_tree();
    let dst_arg = dest.join("named");
    let mut cmd = assert_cmd::Command::cargo_bin("rlink").unwrap();
    cmd.current_dir(&sub)
        .args([".", dst_arg.to_str().unwrap()])
        .assert()
        .success();
    assert!(are_files_hardlinked(
        &sub.join("file.txt"),
        &dest.join("named").join("file.txt")
    ));
}

// ── Reused-destination-directory lockdown under --require-toctou-safe (sudo) ──
//
// rlink mirror of the copy primary-blocker guard. rlink has its OWN finalize
// (`link_dir_contents`), a distinct restore site from copy's, so it is exercised
// separately. Gated to the sudo CI job (name contains `sudo`, `#[ignore]`).

fn passwordless_sudo_available() -> bool {
    let ok = std::process::Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .is_ok_and(|s| s.success());
    if !ok {
        eprintln!("Skipping test: passwordless sudo not available");
    }
    ok
}

/// Primary blocker guard (rlink): a privileged copier secures a foreign-owned reused
/// directory then RESTORES the original owner at finalize. rlink defaults to
/// `preserve_all`, so we force `--preserve-settings none` to make the restore the
/// only owner change — the reused directory must end owned by the original
/// unprivileged user, not the root copier.
#[test]
#[ignore = "requires passwordless sudo"]
fn test_sudo_strict_reuse_restores_foreign_owned_dir_rlink() {
    if !passwordless_sudo_available() {
        return;
    }
    if !common::safedir::openat2_available() {
        eprintln!("Skipping test: kernel lacks openat2(2)");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tmp = std::fs::canonicalize(tmp.path()).unwrap();
    let src = tmp.join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("a.txt"), b"payload").unwrap();
    std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o755)).unwrap();
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o777)).unwrap();
    let orig_uid = std::fs::metadata(&dst).unwrap().uid();
    let status = std::process::Command::new("sudo")
        .args([
            "-n",
            env!("CARGO_BIN_EXE_rlink"),
            "--require-toctou-safe",
            "--preserve-settings",
            "none",
            "--overwrite",
        ])
        .arg(&src)
        .arg(&dst)
        .status()
        .expect("failed to run sudo rlink");
    assert!(
        status.success(),
        "sudo rlink --require-toctou-safe must succeed"
    );
    assert!(
        dst.join("a.txt").exists(),
        "child must be hard-linked into the reused directory"
    );
    assert_eq!(
        std::fs::metadata(&dst).unwrap().uid(),
        orig_uid,
        "reused dir owner uid must be restored to the original, not left as the root copier"
    );
}

#[test]
fn json_summary_is_one_object_with_exact_counters_and_stats() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir_all(src.join("sub")).unwrap();
    std::fs::write(src.join("a"), "aaa").unwrap();
    std::fs::write(src.join("sub").join("b"), "bbbb").unwrap();
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args(["--summary", "--output-format", "json"])
        .arg(&src)
        .arg(&dst)
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let summary: serde_json::Value = serde_json::from_str(stdout.trim_end()).unwrap();
    assert_eq!(summary["hard_links_created"], 2);
    assert_eq!(summary["copy_summary"]["directories_created"], 2);
    assert_eq!(summary["copy_summary"]["files_copied"], 0);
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
    assert!(dst.join("sub").join("b").exists());
}

#[tokio::test]
async fn json_progress_reports_completed_hard_links() {
    let (src, dst, _) = setup_test_env();
    common::filegen::filegen(
        common::get_progress(),
        &common::filegen::FileGenConfig::new(src.path(), vec![], 12, 1),
    )
    .await
    .unwrap();
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args([
            "--progress-type=json-lines",
            "--progress-delay=50ms",
            "--max-files-in-flight=1",
            "--ops-throttle=25",
        ])
        .arg(src.path())
        .arg(dst.path().join("links"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .any(|frame| {
                frame["schema"] == "rcp-progress-v1"
                    && frame["files_copied"] == 0
                    && (1..12).contains(&frame["hard_links_created"].as_u64().unwrap())
            }),
        "{stderr}"
    );
}

fn set_file_mtime_secs(path: &std::path::Path, secs: u64) {
    let time = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs);
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(time)
        .unwrap();
}

#[test]
fn update_compare_content_links_identical_bytes_and_copies_differing_without_lossy_flag() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let update = dir.path().join("update");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&update).unwrap();
    let old = 1_600_000_000;
    let new = 1_700_000_000;
    let payload: Vec<u8> = (0u32..(150 * 1024)).map(|i| (i % 251) as u8).collect();
    let mut modified = payload.clone();
    modified[90 * 1024] ^= 0xff;
    // 1. identical bytes + different mtime -> hard-linked from src
    std::fs::write(src.join("same.bin"), &payload).unwrap();
    std::fs::write(update.join("same.bin"), &payload).unwrap();
    set_file_mtime_secs(&src.join("same.bin"), old);
    set_file_mtime_secs(&update.join("same.bin"), new);
    // 2. same size + same mtime + differing bytes -> copied from update
    std::fs::write(src.join("diff.bin"), &payload).unwrap();
    std::fs::write(update.join("diff.bin"), &modified).unwrap();
    set_file_mtime_secs(&src.join("diff.bin"), new);
    set_file_mtime_secs(&update.join("diff.bin"), new);
    // 3. 0-byte identical -> hard-linked from src
    std::fs::write(src.join("empty.bin"), b"").unwrap();
    std::fs::write(update.join("empty.bin"), b"").unwrap();
    set_file_mtime_secs(&src.join("empty.bin"), old);
    set_file_mtime_secs(&update.join("empty.bin"), new);
    // dry-run first: must succeed with --preserve-settings=none WITHOUT --allow-lossy-update
    assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args([
            "--update-compare=content",
            "--preserve-settings=none",
            "--dry-run=brief",
            "--update",
        ])
        .arg(&update)
        .args([&src, &dst])
        .assert()
        .success()
        .stdout(predicates::str::contains("would link file"))
        .stdout(predicates::str::contains("would copy"));
    assert!(!dst.exists(), "dry-run must not create destination");
    // real run: must succeed with --preserve-settings=none WITHOUT --allow-lossy-update
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args([
            "--update-compare=content",
            "--preserve-settings=none",
            "--summary",
            "--output-format=json",
            "--update",
        ])
        .arg(&update)
        .args([&src, &dst])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "rlink --update-compare=content failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["hard_links_created"], 2);
    assert_eq!(summary["copy_summary"]["files_copied"], 1);
    assert_eq!(
        std::fs::metadata(dst.join("same.bin")).unwrap().ino(),
        std::fs::metadata(src.join("same.bin")).unwrap().ino(),
        "same.bin must be hard-linked to src"
    );
    assert_eq!(
        std::fs::metadata(dst.join("empty.bin")).unwrap().ino(),
        std::fs::metadata(src.join("empty.bin")).unwrap().ino(),
        "empty.bin must be hard-linked to src"
    );
    assert_ne!(
        std::fs::metadata(dst.join("diff.bin")).unwrap().ino(),
        std::fs::metadata(src.join("diff.bin")).unwrap().ino(),
        "diff.bin must be copied rather than hard-linked"
    );
    assert_eq!(std::fs::read(dst.join("diff.bin")).unwrap(), modified);
}

#[test]
fn overwrite_compare_content_controls_delegated_update_copy() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let update = dir.path().join("update");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&update).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let old = 1_600_000_000;
    let new = 1_700_000_000;
    // update differs from src for both files so rlink delegates both to copy
    std::fs::write(src.join("keep.bin"), b"src-v1").unwrap();
    std::fs::write(update.join("keep.bin"), b"upd-v2").unwrap();
    std::fs::write(dst.join("keep.bin"), b"upd-v2").unwrap();
    set_file_mtime_secs(&update.join("keep.bin"), new);
    set_file_mtime_secs(&dst.join("keep.bin"), old);
    let keep_dst_ino = std::fs::metadata(dst.join("keep.bin")).unwrap().ino();
    std::fs::write(src.join("replace.bin"), b"src-v1").unwrap();
    std::fs::write(update.join("replace.bin"), b"upd-v2").unwrap();
    std::fs::write(dst.join("replace.bin"), b"old-v2").unwrap();
    set_file_mtime_secs(&update.join("replace.bin"), new);
    set_file_mtime_secs(&dst.join("replace.bin"), new);
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args([
            "--overwrite",
            "--overwrite-compare=content",
            "--update-compare=content",
            "--preserve-settings=none",
            "--summary",
            "--output-format=json",
            "--update",
        ])
        .arg(&update)
        .args([&src, &dst])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "rlink --overwrite --overwrite-compare=content failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["copy_summary"]["files_unchanged"], 1);
    assert_eq!(summary["copy_summary"]["files_copied"], 1);
    assert_eq!(
        std::fs::metadata(dst.join("keep.bin")).unwrap().ino(),
        keep_dst_ino,
        "keep.bin already matches update content and must stay untouched"
    );
    assert_eq!(std::fs::read(dst.join("replace.bin")).unwrap(), b"upd-v2");
}

#[test]
fn update_compare_content_respects_iops_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let update = dir.path().join("update");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&update).unwrap();
    let old = 1_600_000_000;
    let new = 1_700_000_000;
    let payload = vec![0xA5u8; 100 * 1024];
    for idx in 0..4 {
        let name = format!("file_{idx}.bin");
        std::fs::write(src.join(&name), &payload).unwrap();
        std::fs::write(update.join(&name), &payload).unwrap();
        set_file_mtime_secs(&src.join(&name), old);
        set_file_mtime_secs(&update.join(&name), new);
    }
    // 4 files × 100 KiB / 1024 B = 400 tokens; at 1000 IOPS (100 tokens/100ms, initial 100),
    // acquiring all 400 tokens requires at least 3 replenish intervals (~300ms).
    let start = std::time::Instant::now();
    let output = assert_cmd::Command::cargo_bin("rlink")
        .unwrap()
        .args([
            "--update-compare=content",
            "--preserve-settings=none",
            "--chunk-size=1024",
            "--iops-throttle=1000",
            "--summary",
            "--output-format=json",
            "--update",
        ])
        .arg(&update)
        .args([&src, &dst])
        .output()
        .unwrap();
    let elapsed = start.elapsed();
    assert!(
        output.status.success(),
        "rlink --update-compare=content --iops-throttle failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["hard_links_created"], 4);
    assert_eq!(summary["copy_summary"]["files_copied"], 0);
    assert!(
        elapsed >= std::time::Duration::from_millis(250),
        "expected rlink content comparison to wait on --iops-throttle (>= 250ms), finished in {elapsed:?}"
    );
}
