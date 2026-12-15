use predicates::prelude::PredicateBooleanExt;
use std::os::unix::fs::PermissionsExt;

#[test]
fn check_rcp_help() {
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.arg("--help").assert().success();
}

#[path = "support/fixtures.rs"]
mod fixtures;
use fixtures::{create_symlink, create_test_file, get_file_content, get_file_mode, setup_test_env};

#[test]
fn test_preserve_permissions_basic() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "test content", 0o755);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(get_file_mode(&dst_file), 0o755);
    assert_eq!(get_file_content(&dst_file), "test content");
}

#[test]
fn test_preserve_permissions_complex() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("special.txt");
    let dst_file = dst_dir.path().join("special.txt");
    create_test_file(&src_file, "special content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(get_file_mode(&dst_file), 0o644);
}

#[test]
fn test_preserve_settings_file_specific() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("file.txt");
    let dst_file = dst_dir.path().join("file.txt");
    create_test_file(&src_file, "content", 0o777);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve-settings",
        "f:0644",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(get_file_mode(&dst_file), 0o644);
}

#[test]
fn test_no_preserve_permissions() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "test content", 0o755);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(get_file_content(&dst_file), "test content");
}

#[test]
fn test_overwrite_behavior() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    // use different sizes so the default size,mtime comparison must replace the destination
    create_test_file(&src_file, "new content with a different size", 0o644);
    create_test_file(&dst_file, "old content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--overwrite",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(
        get_file_content(&dst_file),
        "new content with a different size"
    );
}

#[test]
fn test_overwrite_fail_without_flag() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "new content", 0o644);
    create_test_file(&dst_file, "old content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .failure();
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_weird_permissions() {
    let (src_dir, dst_dir) = setup_test_env();
    // Test cases for files that can be read (owner has read permission)
    let readable_test_cases = [
        (0o400, "read only"),
        (0o444, "read all"),
        (0o644, "rw-r--r--"),
        (0o755, "rwxr-xr-x"),
        (0o2755, "setgid + rwxr-xr-x"),
        (0o4755, "setuid + rwxr-xr-x"),
        (0o6755, "setuid+setgid + rwxr-xr-x"),
        (0o1755, "sticky + rwxr-xr-x"),
    ];
    for (mode, description) in readable_test_cases {
        let src_file = src_dir.path().join(format!("test_{mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{mode:o}.txt"));
        create_test_file(&src_file, description, mode);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([
            "--preserve",
            src_file.to_str().unwrap(),
            dst_file.to_str().unwrap(),
        ])
        .assert()
        .success();
        // Note: Some special permission bits (setuid/setgid/sticky) might be stripped
        // during copy operations for security reasons, so we check the content first
        assert_eq!(get_file_content(&dst_file), description);
        let actual_mode = get_file_mode(&dst_file);
        let expected_mode = mode;
        if actual_mode != expected_mode {
            eprintln!(
                "WARNING: Permission mode changed for {expected_mode:o} -> {actual_mode:o} ({description})"
            );
            eprintln!("This might be expected behavior for special permission bits");
        }
    }
}

#[test]
fn test_unreadable_permissions_fail() {
    let (src_dir, dst_dir) = setup_test_env();
    // Test cases for files that cannot be read (no read permission for owner)
    let unreadable_test_cases = [
        (0o000, "no permissions"),
        (0o001, "execute only"),
        (0o002, "write only"),
        (0o111, "execute all"),
        (0o222, "write all"),
    ];
    for (mode, description) in unreadable_test_cases {
        let src_file = src_dir.path().join(format!("test_{mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{mode:o}.txt"));
        create_test_file(&src_file, description, mode);
        // These should fail because the file cannot be read
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([
            "--preserve",
            src_file.to_str().unwrap(),
            dst_file.to_str().unwrap(),
        ])
        .assert()
        .failure();
        // Verify the destination file was not created
        assert!(
            !dst_file.exists(),
            "Destination file should not exist for unreadable source with mode {mode:o}"
        );
    }
}

#[test]
fn test_directory_permissions() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_subdir = src_dir.path().join("subdir");
    let dst_subdir = dst_dir.path().join("subdir");
    std::fs::create_dir(&src_subdir).unwrap();
    std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(0o750)).unwrap();
    let src_file = src_subdir.join("file.txt");
    create_test_file(&src_file, "content", 0o640);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(get_file_mode(&dst_subdir), 0o750);
    assert_eq!(get_file_mode(&dst_subdir.join("file.txt")), 0o640);
}

#[test]
fn test_fail_early_flag() {
    let (src_dir, dst_dir) = setup_test_env();
    let valid_src = src_dir.path().join("valid.txt");
    let invalid_src = src_dir.path().join("nonexistent.txt");
    create_test_file(&valid_src, "content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--fail-early",
        invalid_src.to_str().unwrap(),
        dst_dir.path().join("out.txt").to_str().unwrap(),
    ])
    .assert()
    .failure();
}

#[test]
fn test_symlink_copy_default() {
    let (src_dir, dst_dir) = setup_test_env();
    let target_file = src_dir.path().join("target.txt");
    let src_symlink = src_dir.path().join("link.txt");
    let dst_symlink = dst_dir.path().join("link.txt");
    create_test_file(&target_file, "target content", 0o644);
    create_symlink(&target_file, &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_symlink.to_str().unwrap(), dst_symlink.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_symlink.is_symlink());
    assert_eq!(std::fs::read_link(&dst_symlink).unwrap(), target_file);
}

#[test]
fn test_symlink_dereference() {
    let (src_dir, dst_dir) = setup_test_env();
    let target_file = src_dir.path().join("target.txt");
    let src_symlink = src_dir.path().join("link.txt");
    let dst_file = dst_dir.path().join("link.txt");
    create_test_file(&target_file, "target content", 0o644);
    create_symlink(&target_file, &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--dereference",
        src_symlink.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_file.is_file());
    assert!(!dst_file.is_symlink());
    assert_eq!(get_file_content(&dst_file), "target content");
}

#[test]
fn test_broken_symlink() {
    let (src_dir, dst_dir) = setup_test_env();
    let nonexistent_target = src_dir.path().join("nonexistent.txt");
    let src_symlink = src_dir.path().join("broken_link.txt");
    let dst_symlink = dst_dir.path().join("broken_link.txt");
    create_symlink(&nonexistent_target, &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_symlink.to_str().unwrap(), dst_symlink.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_symlink.is_symlink());
    assert_eq!(
        std::fs::read_link(&dst_symlink).unwrap(),
        nonexistent_target
    );
}

#[test]
fn test_circular_symlink() {
    let (src_dir, dst_dir) = setup_test_env();
    let link1 = src_dir.path().join("link1.txt");
    let link2 = src_dir.path().join("link2.txt");
    let dst_link = dst_dir.path().join("link1.txt");
    create_symlink(&link2, &link1);
    create_symlink(&link1, &link2);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([link1.to_str().unwrap(), dst_link.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_link.is_symlink());
}

#[test]
fn test_symlink_chain() {
    let (src_dir, dst_dir) = setup_test_env();
    let target = src_dir.path().join("target.txt");
    let link1 = src_dir.path().join("link1.txt");
    let link2 = src_dir.path().join("link2.txt");
    let link3 = src_dir.path().join("link3.txt");
    let dst_link = dst_dir.path().join("link3.txt");
    create_test_file(&target, "final target", 0o644);
    create_symlink(&target, &link1);
    create_symlink(&link1, &link2);
    create_symlink(&link2, &link3);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([link3.to_str().unwrap(), dst_link.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_link.is_symlink());
    assert_eq!(std::fs::read_link(&dst_link).unwrap(), link2);
}

#[test]
fn test_symlink_chain_dereference() {
    let (src_dir, dst_dir) = setup_test_env();
    let target = src_dir.path().join("target.txt");
    let link1 = src_dir.path().join("link1.txt");
    let link2 = src_dir.path().join("link2.txt");
    let link3 = src_dir.path().join("link3.txt");
    let dst_file = dst_dir.path().join("link3.txt");
    create_test_file(&target, "final target", 0o644);
    create_symlink(&target, &link1);
    create_symlink(&link1, &link2);
    create_symlink(&link2, &link3);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--dereference",
        link3.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_file.is_file());
    assert!(!dst_file.is_symlink());
    assert_eq!(get_file_content(&dst_file), "final target");
}

#[test]
fn test_relative_symlink() {
    let (src_dir, dst_dir) = setup_test_env();
    let target = src_dir.path().join("target.txt");
    let src_symlink = src_dir.path().join("rel_link.txt");
    let dst_symlink = dst_dir.path().join("rel_link.txt");
    create_test_file(&target, "relative target", 0o644);
    create_symlink(std::path::Path::new("target.txt"), &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_symlink.to_str().unwrap(), dst_symlink.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_symlink.is_symlink());
    assert_eq!(
        std::fs::read_link(&dst_symlink).unwrap(),
        std::path::Path::new("target.txt")
    );
}

#[test]
fn test_absolute_symlink() {
    let (src_dir, dst_dir) = setup_test_env();
    let target = src_dir.path().join("target.txt");
    let src_symlink = src_dir.path().join("abs_link.txt");
    let dst_symlink = dst_dir.path().join("abs_link.txt");
    create_test_file(&target, "absolute target", 0o644);
    create_symlink(&target, &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_symlink.to_str().unwrap(), dst_symlink.to_str().unwrap()])
        .assert()
        .success();
    assert!(dst_symlink.is_symlink());
    assert_eq!(std::fs::read_link(&dst_symlink).unwrap(), target);
}

#[test]
fn test_symlink_permissions_preserve() {
    let (src_dir, dst_dir) = setup_test_env();
    let target = src_dir.path().join("target.txt");
    let src_symlink = src_dir.path().join("link.txt");
    let dst_symlink = dst_dir.path().join("link.txt");
    create_test_file(&target, "target content", 0o755);
    create_symlink(&target, &src_symlink);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_symlink.to_str().unwrap(),
        dst_symlink.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_symlink.is_symlink());
    assert_eq!(std::fs::read_link(&dst_symlink).unwrap(), target);
}

#[test]
fn test_edge_case_empty_file() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("empty.txt");
    let dst_file = dst_dir.path().join("empty.txt");
    create_test_file(&src_file, "", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(get_file_content(&dst_file), "");
}

#[test]
fn test_edge_case_large_file() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("large.txt");
    let dst_file = dst_dir.path().join("large.txt");
    let large_content = "x".repeat(1024 * 1024);
    create_test_file(&src_file, &large_content, 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(get_file_content(&dst_file), large_content);
}

#[test]
fn test_edge_case_unicode_filename() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("файл_测试_🚀.txt");
    let dst_file = dst_dir.path().join("файл_测试_🚀.txt");
    create_test_file(&src_file, "unicode content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(get_file_content(&dst_file), "unicode content");
}

#[test]
fn test_edge_case_special_chars_filename() {
    let (src_dir, dst_dir) = setup_test_env();
    let special_names = [
        "file with spaces.txt",
        "file-with-dashes.txt",
        "file_with_underscores.txt",
        "file.with.dots.txt",
        "file@with@symbols.txt",
        "UPPERCASE.TXT",
    ];
    for name in special_names {
        let src_file = src_dir.path().join(name);
        let dst_file = dst_dir.path().join(name);
        create_test_file(&src_file, &format!("content for {name}"), 0o644);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
            .assert()
            .success();
        assert_eq!(get_file_content(&dst_file), format!("content for {name}"));
    }
}

#[test]
fn test_edge_case_multiple_files_to_directory() {
    let (src_dir, dst_dir) = setup_test_env();
    let src1 = src_dir.path().join("file1.txt");
    let src2 = src_dir.path().join("file2.txt");
    let src3 = src_dir.path().join("file3.txt");
    create_test_file(&src1, "content1", 0o644);
    create_test_file(&src2, "content2", 0o755);
    create_test_file(&src3, "content3", 0o600);
    let dst_path = format!("{}/", dst_dir.path().to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src1.to_str().unwrap(),
        src2.to_str().unwrap(),
        src3.to_str().unwrap(),
        &dst_path,
    ])
    .assert()
    .success();
    assert_eq!(
        get_file_content(&dst_dir.path().join("file1.txt")),
        "content1"
    );
    assert_eq!(
        get_file_content(&dst_dir.path().join("file2.txt")),
        "content2"
    );
    assert_eq!(
        get_file_content(&dst_dir.path().join("file3.txt")),
        "content3"
    );
    assert_eq!(get_file_mode(&dst_dir.path().join("file1.txt")), 0o644);
    assert_eq!(get_file_mode(&dst_dir.path().join("file2.txt")), 0o755);
    assert_eq!(get_file_mode(&dst_dir.path().join("file3.txt")), 0o600);
}

#[test]
fn test_edge_case_deep_directory_structure() {
    let (src_dir, dst_dir) = setup_test_env();
    let deep_path = src_dir
        .path()
        .join("level1")
        .join("level2")
        .join("level3")
        .join("level4")
        .join("level5");
    std::fs::create_dir_all(&deep_path).unwrap();
    let deep_file = deep_path.join("deep_file.txt");
    create_test_file(&deep_file, "deep content", 0o755);
    let src_root = src_dir.path().join("level1");
    let dst_root = dst_dir.path().join("level1");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_root.to_str().unwrap(),
        dst_root.to_str().unwrap(),
    ])
    .assert()
    .success();
    let dst_deep_file = dst_dir
        .path()
        .join("level1")
        .join("level2")
        .join("level3")
        .join("level4")
        .join("level5")
        .join("deep_file.txt");
    assert_eq!(get_file_content(&dst_deep_file), "deep content");
    assert_eq!(get_file_mode(&dst_deep_file), 0o755);
}

#[test]
fn test_edge_case_mixed_symlinks_and_files() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_subdir = src_dir.path().join("mixed");
    std::fs::create_dir(&src_subdir).unwrap();
    let regular_file = src_subdir.join("regular.txt");
    let target_file = src_subdir.join("target.txt");
    let symlink_file = src_subdir.join("symlink.txt");
    create_test_file(&regular_file, "regular content", 0o644);
    create_test_file(&target_file, "target content", 0o755);
    create_symlink(&target_file, &symlink_file);
    let dst_subdir = dst_dir.path().join("mixed");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(
        get_file_content(&dst_subdir.join("regular.txt")),
        "regular content"
    );
    assert_eq!(
        get_file_content(&dst_subdir.join("target.txt")),
        "target content"
    );
    assert!(dst_subdir.join("symlink.txt").is_symlink());
    assert_eq!(get_file_mode(&dst_subdir.join("regular.txt")), 0o644);
    assert_eq!(get_file_mode(&dst_subdir.join("target.txt")), 0o755);
}

#[test]
fn test_verbose_output_demo() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "source content", 0o644);
    create_test_file(&dst_file, "destination content", 0o644);
    // Add delay and modify source to ensure overwrite happens
    std::thread::sleep(std::time::Duration::from_millis(10));
    std::fs::write(&src_file, "source content").unwrap();
    // This should succeed with verbose output
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--overwrite",
        "--verbose",
        src_file.to_str().unwrap(),
        dst_file.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert_eq!(get_file_content(&dst_file), "source content");
}

#[test]
fn test_failure_output_demo() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "source content", 0o644);
    create_test_file(&dst_file, "destination content", 0o644);
    // This should fail because we don't use --overwrite
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .failure();
}

#[test]
fn test_symlink_chain_dereference_integration() {
    let (src_dir, dst_dir) = setup_test_env();
    // Create a chain of symlinks: foo -> bar -> baz (actual file)
    let baz_file = src_dir.path().join("baz_file.txt");
    create_test_file(&baz_file, "final content", 0o644);
    let bar_link = src_dir.path().join("bar");
    let foo_link = src_dir.path().join("foo");
    // Create chain: foo -> bar -> baz_file.txt
    create_symlink(&baz_file, &bar_link);
    create_symlink(&bar_link, &foo_link);
    // Create a source directory with the symlink chain
    let src_subdir = src_dir.path().join("chaintest");
    std::fs::create_dir(&src_subdir).unwrap();
    // Create symlinks in the test directory that represent the chain
    create_symlink(&foo_link, &src_subdir.join("foo"));
    create_symlink(&bar_link, &src_subdir.join("bar"));
    create_symlink(&baz_file, &src_subdir.join("baz"));
    let dst_subdir = dst_dir.path().join("chaintest");
    // Test with dereference - should copy 3 files with same content
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--dereference",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    // Verify all three are now regular files with the same content
    let foo_content = get_file_content(&dst_subdir.join("foo"));
    let bar_content = get_file_content(&dst_subdir.join("bar"));
    let baz_content = get_file_content(&dst_subdir.join("baz"));
    assert_eq!(foo_content, "final content");
    assert_eq!(bar_content, "final content");
    assert_eq!(baz_content, "final content");
    // Verify they are all regular files, not symlinks
    assert!(dst_subdir.join("foo").is_file());
    assert!(dst_subdir.join("bar").is_file());
    assert!(dst_subdir.join("baz").is_file());
    assert!(!dst_subdir.join("foo").is_symlink());
    assert!(!dst_subdir.join("bar").is_symlink());
    assert!(!dst_subdir.join("baz").is_symlink());
}

#[test]
fn test_symlink_chain_no_dereference_integration() {
    let (src_dir, dst_dir) = setup_test_env();
    // Create a chain of symlinks: foo -> bar -> baz (actual file)
    let baz_file = src_dir.path().join("baz_file.txt");
    create_test_file(&baz_file, "final content", 0o644);
    let bar_link = src_dir.path().join("bar");
    let foo_link = src_dir.path().join("foo");
    // Create chain: foo -> bar -> baz_file.txt
    create_symlink(&baz_file, &bar_link);
    create_symlink(&bar_link, &foo_link);
    // Create a source directory with the symlink chain
    let src_subdir = src_dir.path().join("chaintest");
    std::fs::create_dir(&src_subdir).unwrap();
    // Create symlinks in the test directory that represent the chain
    create_symlink(&foo_link, &src_subdir.join("foo"));
    create_symlink(&bar_link, &src_subdir.join("bar"));
    create_symlink(&baz_file, &src_subdir.join("baz"));
    let dst_subdir = dst_dir.path().join("chaintest");
    // Test without dereference - should preserve symlinks
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
        .assert()
        .success();
    // Verify all three remain as symlinks
    assert!(dst_subdir.join("foo").is_symlink());
    assert!(dst_subdir.join("bar").is_symlink());
    assert!(dst_subdir.join("baz").is_symlink());
    // Verify symlink targets are preserved
    assert_eq!(
        std::fs::read_link(dst_subdir.join("foo")).unwrap(),
        foo_link
    );
    assert_eq!(
        std::fs::read_link(dst_subdir.join("bar")).unwrap(),
        bar_link
    );
    assert_eq!(
        std::fs::read_link(dst_subdir.join("baz")).unwrap(),
        baz_file
    );
}

#[test]
fn test_dereference_directory_symlink_integration() {
    let (src_dir, dst_dir) = setup_test_env();
    // Create a directory with specific permissions and files
    let target_dir = src_dir.path().join("target_directory");
    std::fs::create_dir(&target_dir).unwrap();
    std::fs::set_permissions(&target_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    create_test_file(&target_dir.join("file1.txt"), "content1", 0o644);
    create_test_file(&target_dir.join("file2.txt"), "content2", 0o600);
    // Create a symlink pointing to the directory
    let dir_symlink = src_dir.path().join("dir_link");
    create_symlink(&target_dir, &dir_symlink);
    let dst_path = dst_dir.path().join("copied_directory");
    // Test with dereference - should copy as a directory with preserved permissions
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--dereference",
        "--preserve",
        dir_symlink.to_str().unwrap(),
        dst_path.to_str().unwrap(),
    ])
    .assert()
    .success();
    // Verify the result is a directory, not a symlink
    assert!(dst_path.is_dir());
    assert!(!dst_path.is_symlink());
    // Verify directory permissions preserved
    assert_eq!(get_file_mode(&dst_path), 0o755);
    // Verify files were copied with correct content and permissions
    assert_eq!(get_file_content(&dst_path.join("file1.txt")), "content1");
    assert_eq!(get_file_content(&dst_path.join("file2.txt")), "content2");
    assert_eq!(get_file_mode(&dst_path.join("file1.txt")), 0o644);
    assert_eq!(get_file_mode(&dst_path.join("file2.txt")), 0o600);
}

#[test]
fn test_dereference_file_symlink_permissions_integration() {
    let (src_dir, dst_dir) = setup_test_env();
    // Create files with different permissions
    let file1 = src_dir.path().join("file1.txt");
    let file2 = src_dir.path().join("file2.txt");
    create_test_file(&file1, "content1", 0o755);
    create_test_file(&file2, "content2", 0o640);
    // Create symlinks to these files
    let symlink1 = src_dir.path().join("symlink1");
    let symlink2 = src_dir.path().join("symlink2");
    create_symlink(&file1, &symlink1);
    create_symlink(&file2, &symlink2);
    let dst_file1 = dst_dir.path().join("copied1.txt");
    let dst_file2 = dst_dir.path().join("copied2.txt");
    // Test copying with dereference and preserve
    let mut cmd1 = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd1.args([
        "--dereference",
        "--preserve",
        symlink1.to_str().unwrap(),
        dst_file1.to_str().unwrap(),
    ])
    .assert()
    .success();
    let mut cmd2 = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd2.args([
        "--dereference",
        "--preserve",
        symlink2.to_str().unwrap(),
        dst_file2.to_str().unwrap(),
    ])
    .assert()
    .success();
    // Verify results are regular files, not symlinks
    assert!(dst_file1.is_file());
    assert!(!dst_file1.is_symlink());
    assert!(dst_file2.is_file());
    assert!(!dst_file2.is_symlink());
    // Verify content and permissions of target files were preserved
    assert_eq!(get_file_content(&dst_file1), "content1");
    assert_eq!(get_file_content(&dst_file2), "content2");
    assert_eq!(get_file_mode(&dst_file1), 0o755);
    assert_eq!(get_file_mode(&dst_file2), 0o640);
}

// Profiling tests

fn read_chrome_traces(directory: &std::path::Path) -> (serde_json::Value, serde_json::Value) {
    let paths: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(paths.len(), 2, "expected poll and elapsed trace files");
    let elapsed = paths
        .iter()
        .find(|path| path.to_string_lossy().ends_with(".scopes.json"))
        .expect("elapsed trace must have its own suffix");
    let poll = paths.iter().find(|path| *path != elapsed).unwrap();
    let read = |path| {
        let value: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(value.is_array(), "Chrome trace must be a JSON array");
        value
    };
    (read(poll), read(elapsed))
}

#[test]
fn test_chrome_trace_output() {
    let (src_dir, dst_dir) = setup_test_env();
    let trace_dir = tempfile::tempdir().unwrap();
    let trace_prefix = trace_dir.path().join("trace");
    // create some files to copy
    for i in 0..10 {
        create_test_file(
            &src_dir.path().join(format!("file{i}.txt")),
            "content",
            0o644,
        );
    }
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--chrome-trace",
        trace_prefix.to_str().unwrap(),
        src_dir.path().to_str().unwrap(),
        dst_dir.path().join("copied").to_str().unwrap(),
    ])
    .assert()
    .success();
    let (poll, elapsed) = read_chrome_traces(trace_dir.path());
    assert!(
        !poll.as_array().unwrap().is_empty(),
        "poll trace must contain events"
    );
    let scopes = elapsed.as_array().unwrap();
    assert!(scopes.iter().any(|event| event["name"] == "local.copy"));
    assert!(scopes.iter().all(|event| event["ph"] == "X"));
}

#[test]
fn test_flamegraph_output() {
    let (src_dir, dst_dir) = setup_test_env();
    let flame_dir = tempfile::tempdir().unwrap();
    let flame_prefix = flame_dir.path().join("flame");
    // create some files to copy
    for i in 0..10 {
        create_test_file(
            &src_dir.path().join(format!("file{i}.txt")),
            "content",
            0o644,
        );
    }
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--flamegraph",
        flame_prefix.to_str().unwrap(),
        src_dir.path().to_str().unwrap(),
        dst_dir.path().join("copied").to_str().unwrap(),
    ])
    .assert()
    .success();
    // find the generated flamegraph file
    let entries: Vec<_> = std::fs::read_dir(flame_dir.path())
        .unwrap()
        .filter_map(std::result::Result::ok)
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "folded"))
        .collect();
    assert_eq!(entries.len(), 1, "Expected exactly one flamegraph file");
    let flame_file = entries[0].path();
    // verify the flamegraph file is non-empty and contains valid folded stack format
    let content = std::fs::read_to_string(&flame_file).unwrap();
    assert!(!content.is_empty(), "Flamegraph file should not be empty");
    // folded stack format: "stack;frames count"
    for line in content.lines() {
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.rsplitn(2, ' ').collect();
        assert_eq!(
            parts.len(),
            2,
            "Each line should have 'stack count' format: {line}"
        );
        let count: u64 = parts[0].parse().expect("Count should be a number");
        assert!(count > 0, "Count should be positive");
    }
}

#[test]
fn test_profile_level_affects_output() {
    let (src_dir, dst_dir) = setup_test_env();
    let trace_dir = tempfile::tempdir().unwrap();
    let trace_prefix = trace_dir.path().join("trace");
    // create a file to copy
    create_test_file(&src_dir.path().join("file.txt"), "content", 0o644);
    // run with profile-level=error (should capture fewer events)
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--chrome-trace",
        trace_prefix.to_str().unwrap(),
        "--profile-level",
        "error",
        src_dir.path().to_str().unwrap(),
        dst_dir.path().join("copied").to_str().unwrap(),
    ])
    .assert()
    .success();
    let (poll, elapsed) = read_chrome_traces(trace_dir.path());
    assert!(
        poll.as_array().unwrap().is_empty(),
        "error-only poll trace excludes normal copy spans"
    );
    assert!(
        elapsed
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["name"] == "operation"),
        "profile-level must not suppress explicitly enabled elapsed scopes"
    );
}

#[test]
fn test_invalid_profile_level_gives_error() {
    let (src_dir, dst_dir) = setup_test_env();
    let trace_dir = tempfile::tempdir().unwrap();
    let trace_prefix = trace_dir.path().join("trace");
    create_test_file(&src_dir.path().join("file.txt"), "content", 0o644);
    // run with invalid profile-level (should fail with error, not panic)
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--chrome-trace",
        trace_prefix.to_str().unwrap(),
        "--profile-level",
        "invalid_level",
        src_dir.path().to_str().unwrap(),
        dst_dir.path().join("copied").to_str().unwrap(),
    ])
    .assert()
    .failure()
    .stderr(predicates::str::contains("Invalid --profile-level"));
}

fn read_dial9_trace_dir(
    directory: &std::path::Path,
    expected_prefix: &str,
) -> Vec<dial9::analysis::TraceReader> {
    let subdirs: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(expected_prefix))
        })
        .collect();
    assert_eq!(
        subdirs.len(),
        1,
        "expected one dial9 trace dir matching '{expected_prefix}' in {directory:?}, got {subdirs:?}"
    );
    let mut segments: Vec<_> = std::fs::read_dir(&subdirs[0])
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.is_file()
                && (path
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("bin"))
                    || path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.ends_with(".bin.gz")))
        })
        .collect();
    segments.sort();
    assert!(
        !segments.is_empty(),
        "expected at least one sealed dial9 segment in {:?}",
        subdirs[0]
    );
    segments
        .iter()
        .map(|path| {
            dial9::analysis::TraceReader::new(path.to_str().unwrap())
                .unwrap_or_else(|err| panic!("failed to decode {}: {err}", path.display()))
        })
        .collect()
}

#[test]
fn test_dial9_trace_local_copy_output() {
    let (src_dir, dst_dir) = setup_test_env();
    let trace_dir = tempfile::tempdir().unwrap();
    let trace_prefix = trace_dir.path().join("d9");
    for i in 0..20 {
        create_test_file(
            &src_dir.path().join(format!("file{i}.txt")),
            "dial9 local copy payload",
            0o644,
        );
    }
    let output = assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--dial9-trace",
            trace_prefix.to_str().unwrap(),
            "--summary",
            "--output-format=json",
            src_dir.path().to_str().unwrap(),
            dst_dir.path().join("copied").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "rcp --dial9-trace failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Dial9 trace will be written to:"),
        "expected dial9 startup notice in stdout: {stdout}"
    );
    assert!(
        stdout.contains("scopes: tokio,cpu"),
        "expected default scopes in notice: {stdout}"
    );
    // JSON summary must still be the final stdout line after dial9 startup/shutdown
    let last_line = stdout.lines().last().expect("expected JSON summary line");
    let summary: serde_json::Value = serde_json::from_str(last_line)
        .unwrap_or_else(|err| panic!("final stdout line must be JSON ({err}): {last_line}"));
    assert_eq!(summary["files_copied"], 20);
    let readers = read_dial9_trace_dir(trace_dir.path(), "d9-rcp-master-");
    assert!(readers.iter().any(|reader| {
        reader
            .segment_metadata
            .get("rcp.identifier")
            .map(String::as_str)
            == Some("rcp-master")
    }));
    assert!(readers.iter().any(|reader| {
        reader.all_events.iter().any(|event| {
            matches!(
                event,
                dial9::analysis::analysis_events::Dial9Event::PollStartEvent(_)
            )
        })
    }));
}

#[test]
fn test_dial9_trace_quiet_mode_and_custom_scopes() {
    let (src_dir, dst_dir) = setup_test_env();
    let trace_dir = tempfile::tempdir().unwrap();
    let trace_prefix = trace_dir.path().join("d9quiet");
    for i in 0..5 {
        create_test_file(
            &src_dir.path().join(format!("f{i}.txt")),
            "quiet payload",
            0o644,
        );
    }
    let output = assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--quiet",
            "--dial9-trace",
            trace_prefix.to_str().unwrap(),
            "--dial9-trace-scope=tokio,process,tracing",
            "--dial9-max-size=16MiB",
            "--dial9-segment-size=4MiB",
            "--profile-level=trace",
            src_dir.path().to_str().unwrap(),
            dst_dir.path().join("copied").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(
        output.stdout.is_empty(),
        "quiet mode must not print notices to stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let readers = read_dial9_trace_dir(trace_dir.path(), "d9quiet-rcp-master-");
    assert!(readers.iter().any(|reader| {
        reader.all_events.iter().any(|event| {
            matches!(
                event,
                dial9::analysis::analysis_events::Dial9Event::PollStartEvent(_)
            )
        })
    }));
}

#[test]
fn test_dial9_trace_validation_errors_fail_fast() {
    let (src_dir, dst_dir) = setup_test_env();
    create_test_file(&src_dir.path().join("file.txt"), "content", 0o644);
    let trace_dir = tempfile::tempdir().unwrap();
    let prefix = trace_dir.path().join("d9");
    let dst = dst_dir.path().join("copied");
    assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--dial9-trace",
            prefix.to_str().unwrap(),
            "--dial9-trace-scope=sched",
            src_dir.path().to_str().unwrap(),
            dst.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("requires 'tokio'"));
    assert!(!dst.exists(), "failed validation must not run the copy");
    assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--dial9-trace",
            prefix.to_str().unwrap(),
            "--dial9-max-size=8MiB",
            "--dial9-segment-size=16MiB",
            src_dir.path().to_str().unwrap(),
            dst.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("must not exceed"));
    assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--dial9-trace",
            prefix.to_str().unwrap(),
            "--dial9-cpu-frequency=0",
            src_dir.path().to_str().unwrap(),
            dst.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("--dial9-cpu-frequency"));
    // parent path is a regular file so directory creation fails at startup
    let blocker = trace_dir.path().join("not-a-dir");
    std::fs::write(&blocker, b"x").unwrap();
    let blocked_prefix = blocker.join("d9");
    assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--dial9-trace",
            blocked_prefix.to_str().unwrap(),
            src_dir.path().to_str().unwrap(),
            dst.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(predicates::str::contains("dial9 trace directory"));
    assert!(!dst.exists());
}

// Tests for localhost: prefix handling and --force-remote flag

#[test]
fn test_localhost_prefix_performs_local_copy() {
    // localhost:/path should be treated as a local copy (not using rcpd)
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test.txt");
    let dst_file = dst_dir.path().join("test.txt");
    create_test_file(&src_file, "localhost test content", 0o644);
    let src_remote = format!("localhost:{}", src_file.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args(["-v", &src_remote, dst_file.to_str().unwrap()])
        .assert()
        .success()
        // should show warning about localhost being treated as local (logs go to stdout)
        .stdout(predicates::str::contains(
            "Paths with 'localhost:' prefix are treated as local",
        ))
        // should NOT show a prepared rcpd spawn, which would indicate remote mode
        .stdout(predicates::str::contains("Starting prepared rcpd server").not());
    assert_eq!(get_file_content(&dst_file), "localhost test content");
}

#[test]
fn test_localhost_prefix_with_colons_in_path() {
    // localhost: prefix should allow paths with colons that would otherwise be ambiguous
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("file:with:colons.txt");
    let dst_file = dst_dir.path().join("copied.txt");
    create_test_file(&src_file, "colon path content", 0o644);
    let src_remote = format!("localhost:{}", src_file.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args(["-v", &src_remote, dst_file.to_str().unwrap()])
        .assert()
        .success();
    assert_eq!(get_file_content(&dst_file), "colon path content");
}

#[test]
fn test_path_with_colons_is_local() {
    // a path like /tmp/test-2024-01-01T12:30:45.txt should be local (not remote)
    let (src_dir, dst_dir) = setup_test_env();
    let src_file = src_dir.path().join("test-2024-01-01T12:30:45.txt");
    let dst_file = dst_dir.path().join("copied.txt");
    create_test_file(&src_file, "timestamp path content", 0o644);
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args(["-v", src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
        .assert()
        .success()
        // should NOT show warning about localhost (it's just a regular local path, logs go to stdout)
        .stdout(predicates::str::contains("localhost").not())
        // should NOT try to use rcpd
        .stdout(predicates::str::contains("Starting prepared rcpd server").not());
    assert_eq!(get_file_content(&dst_file), "timestamp path content");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_all_preserves_special_bits_on_directories() {
    let test_cases: &[(u32, &str)] = &[
        (0o2755, "setgid"),
        (0o4755, "setuid"),
        (0o1755, "sticky"),
        (0o7755, "setuid+setgid+sticky"),
    ];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir) = setup_test_env();
        let src_subdir = src_dir.path().join("dir");
        let dst_subdir = dst_dir.path().join("dir");
        std::fs::create_dir(&src_subdir).unwrap();
        std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(mode)).unwrap();
        create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([
            "--preserve-settings=all",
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
    }
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_default_strips_special_bits_on_directories() {
    let test_cases: &[(u32, &str)] = &[
        (0o2755, "setgid"),
        (0o4755, "setuid"),
        (0o1755, "sticky"),
        (0o7755, "setuid+setgid+sticky"),
    ];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir) = setup_test_env();
        let src_subdir = src_dir.path().join("dir");
        let dst_subdir = dst_dir.path().join("dir");
        std::fs::create_dir(&src_subdir).unwrap();
        std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(mode)).unwrap();
        create_test_file(&src_subdir.join("file.txt"), "content", 0o644);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([src_subdir.to_str().unwrap(), dst_subdir.to_str().unwrap()])
            .assert()
            .success();
        assert_eq!(
            get_file_mode(&dst_subdir),
            mode & 0o0777,
            "directory special bits not stripped for {description} ({mode:o})"
        );
    }
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_settings_dir_gid_time_7777() {
    let (src_dir, dst_dir) = setup_test_env();
    let src_subdir = src_dir.path().join("parent");
    std::fs::create_dir(&src_subdir).unwrap();
    std::fs::set_permissions(&src_subdir, std::fs::Permissions::from_mode(0o2755)).unwrap();
    let src_child = src_subdir.join("child");
    std::fs::create_dir(&src_child).unwrap();
    std::fs::set_permissions(&src_child, std::fs::Permissions::from_mode(0o1755)).unwrap();
    create_test_file(&src_child.join("file.txt"), "content", 0o4755);
    let dst_subdir = dst_dir.path().join("parent");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve-settings",
        "d:gid,time,7777",
        src_subdir.to_str().unwrap(),
        dst_subdir.to_str().unwrap(),
    ])
    .assert()
    .success();
    // directories should preserve special bits (mode_mask=0o7777)
    assert_eq!(
        get_file_mode(&dst_subdir),
        0o2755,
        "parent dir setgid not preserved"
    );
    assert_eq!(
        get_file_mode(&dst_subdir.join("child")),
        0o1755,
        "child dir sticky not preserved"
    );
    // file should have special bits stripped (default file mode_mask=0o0777)
    assert_eq!(
        get_file_mode(&dst_subdir.join("child").join("file.txt")),
        0o755,
        "file setuid should be stripped"
    );
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_all_preserves_special_bits_on_files() {
    let test_cases: &[(u32, &str)] = &[
        (0o4755, "setuid"),
        (0o2755, "setgid"),
        (0o1755, "sticky"),
        (0o6755, "setuid+setgid"),
        (0o7755, "setuid+setgid+sticky"),
    ];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir) = setup_test_env();
        let src_file = src_dir.path().join(format!("test_{mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{mode:o}.txt"));
        create_test_file(&src_file, description, mode);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([
            "--preserve-settings=all",
            src_file.to_str().unwrap(),
            dst_file.to_str().unwrap(),
        ])
        .assert()
        .success();
        assert_eq!(get_file_content(&dst_file), description);
        assert_eq!(
            get_file_mode(&dst_file),
            mode,
            "file special bits not preserved for {description} ({mode:o})"
        );
    }
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_preserve_settings_file_7777_preserves_special_bits() {
    let test_cases: &[(u32, &str)] = &[
        (0o4755, "setuid"),
        (0o2755, "setgid"),
        (0o1755, "sticky"),
        (0o6755, "setuid+setgid"),
        (0o7755, "setuid+setgid+sticky"),
    ];
    for &(mode, description) in test_cases {
        let (src_dir, dst_dir) = setup_test_env();
        let src_file = src_dir.path().join(format!("test_{mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{mode:o}.txt"));
        create_test_file(&src_file, description, mode);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([
            "--preserve-settings",
            "f:7777",
            src_file.to_str().unwrap(),
            dst_file.to_str().unwrap(),
        ])
        .assert()
        .success();
        assert_eq!(get_file_content(&dst_file), description);
        assert_eq!(
            get_file_mode(&dst_file),
            mode,
            "file special bits not preserved for {description} ({mode:o})"
        );
    }
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot set special permission bits"
)]
#[test]
fn test_default_strips_special_bits_on_files() {
    let test_cases: &[(u32, u32, &str)] = &[
        (0o4755, 0o755, "setuid"),
        (0o2755, 0o755, "setgid"),
        (0o1755, 0o755, "sticky"),
        (0o7777, 0o777, "all special bits"),
    ];
    for &(src_mode, expected_mode, description) in test_cases {
        let (src_dir, dst_dir) = setup_test_env();
        let src_file = src_dir.path().join(format!("test_{src_mode:o}.txt"));
        let dst_file = dst_dir.path().join(format!("test_{src_mode:o}.txt"));
        create_test_file(&src_file, description, src_mode);
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.args([src_file.to_str().unwrap(), dst_file.to_str().unwrap()])
            .assert()
            .success();
        assert_eq!(get_file_content(&dst_file), description);
        assert_eq!(
            get_file_mode(&dst_file),
            expected_mode,
            "file special bits not stripped for {description} ({src_mode:o})"
        );
    }
}

#[test]
fn test_preserve_settings_symlink_uses_symlink_settings() {
    // regression test: set_symlink_metadata must use settings.symlink, not
    // settings.file. with "f:time", only file time is preserved; symlink
    // time should NOT be preserved.
    let (src_dir, dst_dir) = setup_test_env();
    let src_subdir = src_dir.path().join("dir");
    std::fs::create_dir(&src_subdir).unwrap();
    create_test_file(&src_subdir.join("target.txt"), "content", 0o644);
    create_symlink(std::path::Path::new("target.txt"), &src_subdir.join("link"));
    // set symlink mtime to year 2000 so it's clearly distinguishable
    let old_time = filetime::FileTime::from_unix_time(946_684_800, 0);
    filetime::set_symlink_file_times(src_subdir.join("link"), old_time, old_time).unwrap();
    let threshold = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_hours(438_288);
    let src_link_mtime = std::fs::symlink_metadata(src_subdir.join("link"))
        .unwrap()
        .modified()
        .unwrap();
    assert!(
        src_link_mtime < threshold,
        "source symlink mtime should be year 2000"
    );
    // case 1: "f:time" should NOT preserve symlink time (symlink settings are default)
    let dst_subdir1 = dst_dir.path().join("dir");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve-settings",
        "f:time",
        src_subdir.to_str().unwrap(),
        dst_subdir1.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_subdir1.join("link").is_symlink());
    let dst_link1_mtime = std::fs::symlink_metadata(dst_subdir1.join("link"))
        .unwrap()
        .modified()
        .unwrap();
    assert!(
        dst_link1_mtime > threshold,
        "symlink mtime should NOT be preserved with f:time (got old mtime)"
    );
    // case 2: "l:time" SHOULD preserve symlink time
    let dst_dir2 = tempfile::tempdir().unwrap();
    let dst_subdir2 = dst_dir2.path().join("dir");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--preserve-settings",
        "l:time",
        src_subdir.to_str().unwrap(),
        dst_subdir2.to_str().unwrap(),
    ])
    .assert()
    .success();
    assert!(dst_subdir2.join("link").is_symlink());
    let dst_link2_mtime = std::fs::symlink_metadata(dst_subdir2.join("link"))
        .unwrap()
        .modified()
        .unwrap();
    assert!(
        dst_link2_mtime < threshold,
        "symlink mtime should be preserved with l:time (got recent mtime)"
    );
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
fn copies_dot_and_dotdot_source_operands_into_trailing_slash_dest() {
    // The trailing-slash "copy INTO dir" rule must work for `.`/`..` source operands, deriving the
    // basename from the SAME canonicalization the copy operation uses, so `dest/<name>` matches the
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
        // fresh dest per case (rcp refuses to clobber an existing destination entry)
        std::fs::remove_dir_all(&dest).unwrap();
        std::fs::create_dir(&dest).unwrap();
        let dst_arg = format!("{}/", dest.to_str().unwrap());
        let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
        cmd.current_dir(&sub)
            .args([*src, dst_arg.as_str()])
            .assert()
            .success();
        let created = dest.join(expected);
        assert!(
            created.is_file(),
            "operand {src:?} should copy the source into {created:?}"
        );
        assert_eq!(get_file_content(&created), "hello dot");
    }
}

#[test]
fn dot_source_without_trailing_slash_uses_dest_name_verbatim() {
    // Deterministic contrast: WITHOUT a trailing slash the destination is the final name, so the
    // result is knowable from the slash alone, independent of the source spelling. `rcp . X/named`
    // copies the current directory AS `named`.
    let (_root, sub, dest) = setup_dot_operand_tree();
    let dst_arg = dest.join("named");
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.current_dir(&sub)
        .args([".", dst_arg.to_str().unwrap()])
        .assert()
        .success();
    let created = dest.join("named").join("file.txt");
    assert!(created.is_file());
    assert_eq!(get_file_content(&created), "hello dot");
}

#[test]
fn copies_localhost_prefixed_dotdot_source_operand_into_trailing_slash_dest() {
    // A `localhost:`-prefixed source parses as LOCAL (escape hatch), so its basename must be
    // resolved the same way a plain local source is — by canonicalizing `..` — not lexically from
    // the raw string (which still sees the `localhost:` host prefix and rejects the missing
    // basename). `<root>/proj/sub/..` canonicalizes to `<root>/proj`, so the file lands at
    // `dest/proj/sub/file.txt`.
    let (root, sub, dest) = setup_dot_operand_tree();
    let src_arg = format!("localhost:{}/proj/sub/..", root.path().to_str().unwrap());
    let dst_arg = format!("{}/", dest.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.current_dir(&sub)
        .args([src_arg.as_str(), dst_arg.as_str()])
        .assert()
        .success();
    let created = dest.join("proj").join("sub").join("file.txt");
    assert!(
        created.is_file(),
        "localhost-prefixed `..` source should copy into {created:?}"
    );
    assert_eq!(get_file_content(&created), "hello dot");
}

#[test]
fn copies_tilde_dotdot_source_operand_into_trailing_slash_dest() {
    // A `~`-prefixed source is tilde-expanded by the parser before canonicalization; the basename
    // must be derived from the expanded path, not from the literal `~` (which has no real path to
    // canonicalize). With HOME set to `<root>`, `~/proj/sub/..` expands to `<root>/proj/sub/..`,
    // which canonicalizes to `<root>/proj`, so the file lands at `dest/proj/sub/file.txt`.
    let (root, sub, dest) = setup_dot_operand_tree();
    let dst_arg = format!("{}/", dest.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.current_dir(&sub)
        .env("HOME", root.path())
        .args(["~/proj/sub/..", dst_arg.as_str()])
        .assert()
        .success();
    let created = dest.join("proj").join("sub").join("file.txt");
    assert!(
        created.is_file(),
        "tilde-prefixed `..` source should copy into {created:?}"
    );
    assert_eq!(get_file_content(&created), "hello dot");
}

// ── Reused-destination-directory lockdown under --require-toctou-safe (sudo) ──
//
// These need a real uid/gid difference — a directory owned by a user other than the
// privileged copier — so they only run under the sudo-gated CI job (name contains
// `sudo`, `#[ignore]`). They drive the real `rcp` binary and verify filesystem state
// as the unprivileged user afterward, mirroring the rchm sudo tests.

/// True when passwordless sudo is usable; prints a skip note and returns false
/// otherwise (matching the repo's other sudo-gated tests).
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

/// Primary blocker guard (copy): under `--require-toctou-safe` a privileged copier
/// secures a foreign-owned reused directory (chown to itself + 0o700) then RESTORES
/// the original owner at finalize. With the default `preserve_none` the restore is
/// the only owner change, so the reused directory must end owned by the original
/// unprivileged user — NOT the root copier (the v1 "no restore" bug).
/// Under `--require-toctou-safe`, multiple sources are copied SEQUENTIALLY (not concurrently) so two
/// sources that alias to the same destination directory cannot run overlapping reused-directory
/// lockdown/restore lifecycles against it. This exercises that serialized dispatch path and confirms
/// it still copies every source correctly. (Non-sudo — no uid difference needed.)
#[test]
fn strict_multi_source_copies_all_sources() {
    if !common::safedir::openat2_available() {
        eprintln!("Skipping test: kernel lacks openat2(2)");
        return;
    }
    // absolute, symlink-free operands are required under --require-toctou-safe
    let tmp = tempfile::tempdir().unwrap();
    let tmp = std::fs::canonicalize(tmp.path()).unwrap();
    let src_a = tmp.join("src_a");
    let src_b = tmp.join("src_b");
    std::fs::create_dir(&src_a).unwrap();
    std::fs::create_dir(&src_b).unwrap();
    std::fs::write(src_a.join("a.txt"), b"alpha").unwrap();
    std::fs::write(src_b.join("b.txt"), b"bravo").unwrap();
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    // trailing slash: copy the sources INTO the directory (multi-source requires it)
    let dst_arg = format!("{}/", dst.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--require-toctou-safe",
        "--overwrite",
        src_a.to_str().unwrap(),
        src_b.to_str().unwrap(),
        dst_arg.as_str(),
    ])
    .assert()
    .success();
    // both sources were copied via the serialized strict-mode dispatch
    assert_eq!(
        std::fs::read_to_string(dst.join("src_a").join("a.txt")).unwrap(),
        "alpha"
    );
    assert_eq!(
        std::fs::read_to_string(dst.join("src_b").join("b.txt")).unwrap(),
        "bravo"
    );
}

/// Under `--require-toctou-safe`, if a REUSED directory is setgid but the copier cannot preserve
/// `S_ISGID` (a non-privileged copier not in the directory's group — `chmod(2)` clears the bit
/// silently), the lockdown re-stats and FAILS CLOSED rather than let children inherit the wrong
/// group. Setup needs sudo to give the directory a foreign group; the copy itself runs as us
/// (non-root, no `CAP_FSETID`). UNVERIFIED here (no passwordless sudo / second group).
#[test]
#[ignore = "requires passwordless sudo + a foreign-group setup"]
fn test_sudo_strict_reused_setgid_foreign_group_fails_closed() {
    use std::os::unix::fs::MetadataExt;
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
    let our_uid = std::fs::metadata(&src).unwrap().uid();
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    // pre-existing (reused) directory dst/src that we own but with a FOREIGN group (root/0, which we
    // are not a member of) and setgid — established via sudo.
    let reused = dst.join("src");
    std::fs::create_dir(&reused).unwrap();
    let chown_ok = std::process::Command::new("sudo")
        .args([
            "-n",
            "chown",
            &format!("{our_uid}:0"),
            reused.to_str().unwrap(),
        ])
        .status()
        .is_ok_and(|s| s.success());
    if !chown_ok {
        eprintln!("Skipping test: cannot chown to a foreign group");
        return;
    }
    let setgid_ok = std::process::Command::new("sudo")
        .args(["-n", "chmod", "2700", reused.to_str().unwrap()])
        .status()
        .is_ok_and(|s| s.success());
    assert!(setgid_ok, "sudo chmod 2700 must succeed");
    // run the copy as ourselves (non-root, no CAP_FSETID, not in group 0): reusing the setgid
    // dst/src, the interim chmod silently drops setgid → the lockdown re-stat fails closed.
    let dst_arg = format!("{}/", dst.to_str().unwrap());
    let mut cmd = assert_cmd::Command::cargo_bin("rcp").unwrap();
    cmd.args([
        "--require-toctou-safe",
        "--overwrite",
        src.to_str().unwrap(),
        dst_arg.as_str(),
    ]);
    cmd.assert().failure();
    // cleanup: restore a removable mode on the root-owned-group dir
    let _ = std::process::Command::new("sudo")
        .args(["-n", "chmod", "0700", reused.to_str().unwrap()])
        .status();
}

#[test]
#[ignore = "requires passwordless sudo"]
fn test_sudo_strict_reuse_restores_foreign_owned_dir() {
    use std::os::unix::fs::MetadataExt;
    if !passwordless_sudo_available() {
        return;
    }
    if !common::safedir::openat2_available() {
        eprintln!("Skipping test: kernel lacks openat2(2)");
        return;
    }
    // absolute, symlink-free operands are required under --require-toctou-safe
    let tmp = tempfile::tempdir().unwrap();
    let tmp = std::fs::canonicalize(tmp.path()).unwrap();
    let src = tmp.join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("a.txt"), b"payload").unwrap();
    std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o755)).unwrap();
    // reused destination directory, owned by us (the unprivileged user), world-open
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o777)).unwrap();
    let orig_uid = std::fs::metadata(&dst).unwrap().uid();
    let status = std::process::Command::new("sudo")
        .args([
            "-n",
            env!("CARGO_BIN_EXE_rcp"),
            "--require-toctou-safe",
            "--preserve-settings",
            "none",
            "--overwrite",
        ])
        .arg(&src)
        .arg(&dst)
        .status()
        .expect("failed to run sudo rcp");
    assert!(
        status.success(),
        "sudo rcp --require-toctou-safe must succeed"
    );
    // the child was copied (as root) into the locked-then-restored directory
    assert!(
        dst.join("a.txt").exists(),
        "child must be copied into the reused directory"
    );
    // KEY: the reused directory's owner is restored to the original unprivileged user
    assert_eq!(
        std::fs::metadata(&dst).unwrap().uid(),
        orig_uid,
        "reused dir owner uid must be restored to the original, not left as the root copier"
    );
}

/// Per-component restore guard (copy, the v2 blocker): with `--preserve-settings
/// "d:gid"` the reused directory's gid is preserved (from the root-owned source) but
/// its uid is NOT — so the final owner must be (original uid restored, source gid).
/// A binary "any preserve → chown both / skip restore" gate would mis-own a
/// component.
#[test]
#[ignore = "requires passwordless sudo"]
fn test_sudo_strict_reuse_mixed_preserve_dir_gid() {
    use std::os::unix::fs::MetadataExt;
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
    // give the SOURCE a distinct owner (root:root) so its gid (0) differs from ours
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chown", "-R", "0:0"])
            .arg(&src)
            .status()
            .expect("failed to chown src")
            .success()
    );
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o777)).unwrap();
    let orig_uid = std::fs::metadata(&dst).unwrap().uid();
    let status = std::process::Command::new("sudo")
        .args([
            "-n",
            env!("CARGO_BIN_EXE_rcp"),
            "--require-toctou-safe",
            "--preserve-settings",
            "d:gid",
            "--overwrite",
        ])
        .arg(&src)
        .arg(&dst)
        .status()
        .expect("failed to run sudo rcp");
    assert!(status.success(), "sudo rcp must succeed");
    let after = std::fs::metadata(&dst).unwrap();
    // uid NOT preserved → restored to the original unprivileged user
    assert_eq!(
        after.uid(),
        orig_uid,
        "uid is not preserved, so it must be restored to the original (not the root copier)"
    );
    // gid preserved from the (root) source
    assert_eq!(
        after.gid(),
        0,
        "gid must be the preserved source gid (root)"
    );
    // the source tree is root-owned; remove it with sudo so the tempdir drop can finish
    let _ = std::process::Command::new("sudo")
        .args(["-n", "rm", "-rf"])
        .arg(&src)
        .status();
}

/// Fail-closed guard (copy): a NON-root copier that does not own the reused directory
/// cannot chown it, so the lockdown fails closed (EPERM) and NO child is written. We
/// run `rcp` as ourselves into a root-owned, world-writable directory: without the
/// lockdown the 0o777 dir would accept children; with it, the copy fails and writes
/// nothing.
#[test]
#[ignore = "requires passwordless sudo"]
fn test_sudo_strict_reuse_non_owner_fails_closed() {
    use std::os::unix::fs::MetadataExt;
    if !passwordless_sudo_available() {
        return;
    }
    if !common::safedir::openat2_available() {
        eprintln!("Skipping test: kernel lacks openat2(2)");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tmp = std::fs::canonicalize(tmp.path()).unwrap();
    // a file we create reveals our uid; if we are root this test is not meaningful
    let probe = tmp.join(".probe");
    std::fs::write(&probe, b"").unwrap();
    let my_uid = std::fs::metadata(&probe).unwrap().uid();
    let _ = std::fs::remove_file(&probe);
    if my_uid == 0 {
        eprintln!("Skipping test: running as root, cannot exercise non-owner fail-closed");
        return;
    }
    let src = tmp.join("src");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("a.txt"), b"payload").unwrap();
    let dst = tmp.join("dst");
    std::fs::create_dir(&dst).unwrap();
    // make the reused dir owned by root but world-writable, so ONLY ownership blocks the lockdown
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chown", "0:0"])
            .arg(&dst)
            .status()
            .expect("failed to chown dst")
            .success()
    );
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chmod", "0777"])
            .arg(&dst)
            .status()
            .expect("failed to chmod dst")
            .success()
    );
    // run rcp AS OURSELVES: we cannot chown the root-owned dir, so the lockdown fails closed
    assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args(["--require-toctou-safe", "--overwrite", "--fail-early"])
        .arg(&src)
        .arg(&dst)
        .assert()
        .failure();
    assert!(
        !dst.join("a.txt").exists(),
        "no child may be written when the lockdown fails closed"
    );
    // dst is root-owned; remove it with sudo so the tempdir drop can finish
    let _ = std::process::Command::new("sudo")
        .args(["-n", "rm", "-rf"])
        .arg(&dst)
        .status();
}

#[test]
fn local_overwrite_compare_content_respects_iops_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&dst).unwrap();
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    let payload = vec![0x3Cu8; 100 * 1024];
    for idx in 0..4 {
        let name = format!("file_{idx}.bin");
        std::fs::write(src.join(&name), &payload).unwrap();
        std::fs::write(dst.join(&name), &payload).unwrap();
        filetime::set_file_mtime(src.join(&name), new).unwrap();
        filetime::set_file_mtime(dst.join(&name), old).unwrap();
    }
    // 4 identical files × 100 KiB / 1024 B = 400 tokens; at 1000 IOPS (100 tokens/100ms,
    // initial 100), content comparison alone (0 bytes copied) must wait >= 3 replenish ticks.
    let start = std::time::Instant::now();
    let output = assert_cmd::Command::cargo_bin("rcp")
        .unwrap()
        .args([
            "--overwrite",
            "--overwrite-compare=content",
            "--chunk-size=1024",
            "--iops-throttle=1000",
            "--summary",
            "--output-format=json",
        ])
        .args([&src, &dst])
        .output()
        .unwrap();
    let elapsed = start.elapsed();
    assert!(
        output.status.success(),
        "rcp --overwrite --overwrite-compare=content --iops-throttle failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["files_unchanged"], 4);
    assert_eq!(summary["files_copied"], 0);
    assert_eq!(summary["bytes_copied"], 0);
    assert!(
        elapsed >= std::time::Duration::from_millis(250),
        "expected local rcp content comparison to wait on --iops-throttle (>= 250ms), finished in {elapsed:?}"
    );
}
