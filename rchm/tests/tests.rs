use assert_cmd::Command;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

fn rchm() -> Command {
    Command::cargo_bin("rchm").unwrap()
}
fn mode_of(p: &std::path::Path) -> u32 {
    std::fs::symlink_metadata(p).unwrap().permissions().mode() & 0o7777
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn applies_per_type_modes_recursively() {
    let d = tempfile::tempdir().unwrap();
    let sub = d.path().join("sub");
    std::fs::create_dir(&sub).unwrap();
    let f = sub.join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    rchm()
        .args(["--mode", "f:g+w d:g+rwxs"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&f), 0o664);
    assert_eq!(mode_of(&sub), 0o2775);
}

#[test]
fn preserves_mtime_and_moves_ctime() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
    let before = std::fs::symlink_metadata(&f).unwrap();
    let (mtime_ns_before, ctime_ns_before) = (before.mtime_nsec(), before.ctime_nsec());
    let (mtime_s_before, ctime_s_before) = (before.mtime(), before.ctime());
    std::thread::sleep(std::time::Duration::from_millis(1100));
    // apply a mode change (g+w); chmod/chgrp/chown move only ctime, never mtime
    rchm()
        .args(["--mode", "g+w"])
        .arg(d.path())
        .assert()
        .success();
    let after = std::fs::symlink_metadata(&f).unwrap();
    assert_eq!(
        (after.mtime(), after.mtime_nsec()),
        (mtime_s_before, mtime_ns_before),
        "mtime must be preserved"
    );
    assert_ne!(
        (after.ctime(), after.ctime_nsec()),
        (ctime_s_before, ctime_ns_before),
        "ctime is expected to move"
    );
}

#[test]
fn include_filter_changes_matches_not_traversed_dirs() {
    // only the anchored descendant is modified; a same-basename root file and
    // directories entered only to find matches are left untouched.
    let d = tempfile::tempdir().unwrap();
    let sub = d.path().join("sub");
    std::fs::create_dir(&sub).unwrap();
    let txt = sub.join("a.txt");
    let other = sub.join("b.dat");
    let decoy = d.path().join("a.txt");
    std::fs::write(&txt, b"x").unwrap();
    std::fs::write(&other, b"x").unwrap();
    std::fs::write(&decoy, b"x").unwrap();
    std::fs::set_permissions(&txt, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&other, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&decoy, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
    rchm()
        .args(["--mode", "g+w", "--include", "/sub/a.txt"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&txt), 0o664, "matching file must change");
    assert_eq!(
        mode_of(&other),
        0o644,
        "non-matching file must be untouched"
    );
    assert_eq!(
        mode_of(&decoy),
        0o644,
        "same-basename file outside the anchored path must be untouched"
    );
    assert_eq!(mode_of(&sub), 0o755, "traversed-only dir must be untouched");
}

#[test]
fn deep_walk_releases_directory_handles_when_no_change_is_deferred() {
    let root = tempfile::tempdir().unwrap();
    let mut deepest = root.path().to_path_buf();
    for _ in 0..64 {
        deepest.push("d");
    }
    std::fs::create_dir_all(&deepest).unwrap();
    let file = deepest.join("target");
    std::fs::write(&file, b"x").unwrap();

    // 96 descriptors leave room for each ancestor's readable directory and the runtime,
    // but retaining a second descriptor for every one of 64 ancestors exhausts the limit.
    for flags in [&[][..], &["--defer-dir-changes", "--include", "target"]] {
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        Command::new("sh")
            .args(["-c", r#"ulimit -n 96 && exec "$@""#, "sh"])
            .arg(assert_cmd::cargo::cargo_bin("rchm"))
            .args(["--fail-early", "--mode", "f:644 d:u+x"])
            .args(flags)
            .arg(root.path())
            .assert()
            .success();
        assert_eq!(mode_of(&file), 0o644);
    }
}

#[test]
fn skips_already_correct_entries() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o664)).unwrap();
    let out = rchm()
        .args(["--mode", "g+w", "--summary"])
        .arg(d.path())
        .assert()
        .success();
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains("files unchanged: 1"),
        "stdout was: {stdout}"
    );
    assert!(stdout.contains("files changed: 0"), "stdout was: {stdout}");
}

#[test]
fn mode_on_symlink_operand_does_not_follow_to_target() {
    let d = tempfile::tempdir().unwrap();
    let target = d.path().join("target.txt");
    std::fs::write(&target, b"x").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    let link = d.path().join("link");
    symlink(&target, &link).unwrap();
    let target_mode_before = mode_of(&target);
    // mode applies only to files+dirs; symlink mode untouched, target untouched by traversal
    rchm().args(["--mode", "g+w"]).arg(&link).assert().success();
    assert_eq!(
        mode_of(&target),
        target_mode_before,
        "symlink target must be untouched"
    );
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn preserves_setgid_through_mode_change() {
    // a mode change must not disturb the setgid bit. (the chown-clears-setgid
    // restore path needs a real chown and is covered by the compute_plan unit
    // test `plan_preserves_setgid_across_chgrp`.)
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o2775)).unwrap();
    rchm()
        .args(["--mode", "g-w"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&f), 0o2755, "group write removed, setgid kept");
}

#[test]
fn no_setid_masks_explicit_symbolic_and_octal_modes() {
    let d = tempfile::tempdir().unwrap();
    let symbolic = d.path().join("symbolic");
    let octal = d.path().join("octal");
    std::fs::write(&symbolic, b"x").unwrap();
    std::fs::write(&octal, b"x").unwrap();
    std::fs::set_permissions(&symbolic, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&octal, std::fs::Permissions::from_mode(0o755)).unwrap();
    rchm()
        .args(["--no-setid", "--mode", "u+s,g+s"])
        .arg(&symbolic)
        .assert()
        .success();
    rchm()
        .args(["--no-setid", "--mode", "6755"])
        .arg(&octal)
        .assert()
        .success();
    assert_eq!(mode_of(&symbolic), 0o755, "symbolic set-ID bits masked");
    assert_eq!(mode_of(&octal), 0o755, "octal set-ID bits masked");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn no_setid_clears_existing_bits_for_unrelated_mode() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o6755)).unwrap();
    rchm()
        .args(["--no-setid", "--mode", "g+r"])
        .arg(&f)
        .assert()
        .success();
    assert_eq!(mode_of(&f), 0o755, "both existing set-ID bits cleared");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn no_setid_retains_sticky_and_clears_setgid_on_directory() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("dir");
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o3775)).unwrap();
    assert_eq!(mode_of(&dir), 0o3775, "setup mode");
    rchm()
        .args(["--no-setid", "--mode", "d:g+r"])
        .arg(&dir)
        .assert()
        .success();
    assert_eq!(mode_of(&dir), 0o1775, "sticky retained and setgid cleared");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn no_setid_dry_run_reports_but_does_not_clear_bits() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o6755)).unwrap();
    rchm()
        .args(["--no-setid", "--mode", "g+r", "--dry-run", "brief"])
        .arg(&f)
        .assert()
        .success()
        .stdout(predicates::str::contains("mode 6755->0755"));
    assert_eq!(mode_of(&f), 0o6755, "dry-run must retain set-ID bits");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn no_setid_respects_filter_and_per_type_scope() {
    let d = tempfile::tempdir().unwrap();
    let selected = d.path().join("selected.txt");
    let excluded = d.path().join("excluded.log");
    let dir = d.path().join("subdir");
    std::fs::write(&selected, b"x").unwrap();
    std::fs::write(&excluded, b"x").unwrap();
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o4755)).unwrap();
    std::fs::set_permissions(&excluded, std::fs::Permissions::from_mode(0o4755)).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o2775)).unwrap();
    rchm()
        .args(["--no-setid", "--mode", "f:g+r", "--include", "*.txt"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&selected), 0o755, "matching file selected");
    assert_eq!(mode_of(&excluded), 0o4755, "filtered file not selected");
    assert_eq!(mode_of(&dir), 0o2775, "directory has no applicable rule");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn no_setid_clears_bits_for_unchanged_owner_rule() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o4755)).unwrap();
    let uid = std::fs::symlink_metadata(&f).unwrap().uid();
    rchm()
        .args(["--no-setid", "--owner", &uid.to_string()])
        .arg(&f)
        .assert()
        .success();
    assert_eq!(mode_of(&f), 0o755, "applicable owner rule clears setuid");
}

#[test]
fn preorder_dir_lockout_applies_change_then_reports() {
    // default pre-order: removing the dir's own traversal permission applies the change,
    // then can't descend -> reports an error (exit nonzero) but keeps going. Processing
    // contents first instead is what --defer-dir-changes is for (tested separately).
    let d = tempfile::tempdir().unwrap();
    std::fs::write(d.path().join("f.txt"), b"x").unwrap();
    rchm()
        .args(["--mode", "d:a-rwx"])
        .arg(d.path())
        .assert()
        .failure();
    assert_eq!(
        mode_of(d.path()),
        0o000,
        "the directory's own change is applied (pre-order) even though descent fails"
    );
    // restore so tempdir cleanup works
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn dry_run_makes_no_changes() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
    rchm()
        .args(["--mode", "g+w", "--dry-run", "brief"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&f), 0o644, "dry-run must not change anything");
}

#[test]
fn dry_run_filter_skip_preserves_nested_non_utf8_paths() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let d = tempfile::tempdir().unwrap();
    let nested = d.path().join(OsString::from_vec(b"nested-\xff".to_vec()));
    std::fs::create_dir(&nested).unwrap();
    let included = nested.join("keep.txt");
    let excluded = nested.join("skip.log");
    for file in [&included, &excluded] {
        std::fs::write(file, b"unchanged").unwrap();
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    let root_mode = mode_of(d.path());
    let nested_mode = mode_of(&nested);
    for mode in ["brief", "all", "explain"] {
        let output = rchm()
            .args(["--mode", "f:g+w", "--exclude", "*.log", "--dry-run", mode])
            .arg(d.path())
            .assert()
            .success();
        let stdout = String::from_utf8(output.get_output().stdout.clone()).unwrap();
        let skips: Vec<_> = stdout
            .lines()
            .filter(|line| line.starts_with("skip "))
            .collect();
        let expected = match mode {
            "brief" => vec![],
            "all" => vec![format!("skip file {excluded:?}")],
            "explain" => vec![format!("skip file {excluded:?} (excluded by '*.log')")],
            _ => unreachable!(),
        };
        assert_eq!(skips, expected, "dry-run mode {mode}");
        for file in [&included, &excluded] {
            assert_eq!(mode_of(file), 0o644);
            assert_eq!(std::fs::read(file).unwrap(), b"unchanged");
        }
        assert_eq!(mode_of(d.path()), root_mode);
        assert_eq!(mode_of(&nested), nested_mode);
    }
}

#[test]
fn exclude_filter_narrows_the_set() {
    let d = tempfile::tempdir().unwrap();
    let keep = d.path().join("keep.txt");
    let skip = d.path().join("skip.log");
    std::fs::write(&keep, b"x").unwrap();
    std::fs::write(&skip, b"x").unwrap();
    std::fs::set_permissions(&keep, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&skip, std::fs::Permissions::from_mode(0o644)).unwrap();
    rchm()
        .args(["--mode", "g+w", "--exclude", "*.log"])
        .arg(d.path())
        .assert()
        .success();
    assert_eq!(mode_of(&keep), 0o664);
    assert_eq!(mode_of(&skip), 0o644, "*.log must be excluded");
}

#[test]
fn symlink_root_with_trailing_slash_is_not_dereferenced() {
    // a trailing slash on a symlink root must not dereference it into its target dir.
    let d = tempfile::tempdir().unwrap();
    let target = d.path().join("target");
    std::fs::create_dir(&target).unwrap();
    let inside = target.join("f.txt");
    std::fs::write(&inside, b"x").unwrap();
    std::fs::set_permissions(&inside, std::fs::Permissions::from_mode(0o644)).unwrap();
    let link = d.path().join("link");
    symlink(&target, &link).unwrap();
    let mut operand = link.into_os_string();
    operand.push("/");
    rchm()
        .args(["--mode", "g+w"])
        .arg(&operand)
        .assert()
        .success();
    assert_eq!(
        mode_of(&inside),
        0o644,
        "must not descend into the symlink target"
    );
}

#[test]
fn recovers_unreadable_directory() {
    // pre-order default: d:u+rwx makes a 000 dir traversable, then descends and fixes contents.
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("dir000");
    std::fs::create_dir(&dir).unwrap();
    let inner = dir.join("f");
    std::fs::write(&inner, b"x").unwrap();
    std::fs::set_permissions(&inner, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    rchm()
        .args(["--mode", "d:u+rwx f:g+w"])
        .arg(&dir)
        .assert()
        .success();
    assert_eq!(mode_of(&dir), 0o700, "unreadable dir recovered");
    assert_eq!(mode_of(&inner), 0o664, "contents reached after recovery");
}

#[test]
fn child_failure_does_not_block_parent_change() {
    // default keep-going: an unreadable child fails, but the parent's own change still applies.
    let d = tempfile::tempdir().unwrap();
    let parent = d.path().join("parent");
    let child = parent.join("child");
    std::fs::create_dir_all(&child).unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    // the run reports the child failure (exit nonzero) but still changes the parent
    rchm()
        .args(["--mode", "d:g+w"])
        .arg(&parent)
        .assert()
        .failure();
    assert_eq!(
        mode_of(&parent),
        0o720,
        "parent changed despite child failure"
    );
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Runs rchm on a directory whose child cannot be read: both are changed, the child cannot be
/// entered, and the run fails.
fn failed_change(options: &[&str]) -> std::process::Output {
    let d = tempfile::tempdir().unwrap();
    let parent = d.path().join("parent");
    let child = parent.join("child");
    std::fs::create_dir_all(&child).unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    // whether an error is printed with a backtrace is the environment's choice, and a CI runner
    // makes another than a developer's shell: none here
    let output = rchm()
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LIB_BACKTRACE")
        .args(options)
        .args(["--mode", "d:g+w"])
        .arg(&parent)
        .output()
        .unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(output.status.code(), Some(1), "{options:?}");
    output
}

#[test]
fn a_failed_change_prints_the_summary_it_was_asked_for_under_quiet() {
    for options in [
        &["--quiet", "--summary"][..],
        &["--quiet", "--summary", "--fail-early"],
    ] {
        let output = failed_change(options);
        let stdout = String::from_utf8(output.stdout).unwrap();
        // the summary of what was changed, as a run without --quiet prints it after its error
        assert!(
            stdout.starts_with("files changed: 0\nsymlinks changed: 0\ndirectories changed: "),
            "{options:?}: {stdout}"
        );
        assert!(stdout.contains("\nwalltime : "), "{options:?}: {stdout}");
        // --quiet hides the error, and nothing else
        assert!(
            !stdout.contains("Permission denied"),
            "{options:?}: {stdout}"
        );
        assert!(output.stderr.is_empty(), "{options:?}");
    }
}

#[test]
fn a_failed_change_prints_its_error_and_then_the_summary() {
    let output = failed_change(&["--summary"]);
    let stdout = String::from_utf8(output.stdout).unwrap();
    // the error, an empty line and the summary: one after the other
    assert!(
        stdout.contains("for reading: Permission denied (os error 13)\n\nfiles changed: 0\n"),
        "{stdout}"
    );
    assert!(stdout.contains("\ndirectories changed: 2\n"), "{stdout}");
}

#[test]
fn quiet_alone_prints_nothing_for_a_failed_change() {
    let output = failed_change(&["--quiet"]);
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stderr.is_empty());
}

#[test]
fn defer_dir_changes_allows_removing_owner_traversal() {
    // --defer-dir-changes (post-order): process contents first, then strip the dir's perms.
    let d = tempfile::tempdir().unwrap();
    let t = d.path().join("t");
    let sub = t.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    rchm()
        .args(["--mode", "d:a-rwx", "--defer-dir-changes"])
        .arg(&t)
        .assert()
        .success();
    assert_eq!(
        mode_of(&t),
        0o000,
        "dir stripped after its contents were processed"
    );
    // restore so tempdir cleanup works — outermost first to regain traversal
    std::fs::set_permissions(&t, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn defer_dir_changes_with_fail_early_does_not_change_ancestor_after_child_error() {
    // --defer-dir-changes + --fail-early: a child failure must stop the run before the
    // deferred parent change is applied (no changes after the error we were told to stop on).
    let d = tempfile::tempdir().unwrap();
    let parent = d.path().join("parent");
    let child = parent.join("child");
    std::fs::create_dir_all(&child).unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    rchm()
        .args(["--mode", "d:g+w", "--defer-dir-changes", "--fail-early"])
        .arg(&parent)
        .assert()
        .failure();
    assert_eq!(
        mode_of(&parent),
        0o700,
        "fail-early must stop before the deferred parent change"
    );
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Supplementary groups the current user belongs to (for privilege-free chgrp tests).
fn current_groups() -> Vec<u32> {
    let out = std::process::Command::new("id").arg("-G").output().unwrap();
    String::from_utf8(out.stdout)
        .unwrap()
        .split_whitespace()
        .filter_map(|g| g.parse().ok())
        .collect()
}

#[test]
fn defer_dir_changes_keep_going_applies_change_despite_open_failure() {
    // post-order (--defer-dir-changes) + keep-going: a pre-existing 0000 directory cannot be opened
    // to process its contents, so the run reports an error — but the deferred change to the
    // directory itself must still be applied via its O_PATH handle (which works on a 0000 dir).
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("locked");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("inner"), b"x").unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    rchm()
        .args(["--mode", "d:u+rwx", "--defer-dir-changes"])
        .arg(&dir)
        .assert()
        .failure();
    assert_eq!(
        mode_of(&dir),
        0o700,
        "the deferred change is applied even though the directory open failed"
    );
    // dir is now 0o700, so tempdir cleanup can recurse to remove the inner file
}

#[test]
fn owner_change_to_current_uid_is_accepted_and_unchanged() {
    // a file already owned by the current user: --owner <uid> resolves the DSL and the plan
    // correctly accounts it as unchanged — exercises the owner-resolution path without privilege.
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    let uid = std::fs::metadata(&f).unwrap().uid();
    let out = rchm()
        .args(["--owner", &uid.to_string(), "--summary"])
        .arg(&f)
        .assert()
        .success();
    assert_eq!(
        std::fs::metadata(&f).unwrap().uid(),
        uid,
        "the uid is unchanged"
    );
    let stdout = String::from_utf8(out.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains("files unchanged: 1"),
        "stdout was: {stdout}"
    );
    assert!(stdout.contains("files changed: 0"), "stdout was: {stdout}");
}

#[cfg_attr(
    rcp_nix_sandbox,
    ignore = "Nix sandbox cannot change ownership or set-id modes"
)]
#[test]
fn group_change_preserves_setgid_across_chgrp() {
    // changing a setgid file's group to another group the user belongs to needs no privilege; the
    // kernel clears setgid on chgrp, so rchm must restore it (chown-first, then re-chmod).
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o2644)).unwrap();
    let cur_gid = std::fs::symlink_metadata(&f).unwrap().gid();
    assert_eq!(
        mode_of(&f),
        0o2644,
        "setup: the setgid bit must be set before the chgrp"
    );
    let Some(target) = current_groups().into_iter().find(|&g| g != cur_gid) else {
        eprintln!("skipping: the user belongs to only one group, cannot chgrp without privilege");
        return;
    };
    rchm()
        .args(["--group", &target.to_string()])
        .arg(&f)
        .assert()
        .success();
    let after = std::fs::symlink_metadata(&f).unwrap();
    assert_eq!(
        after.gid(),
        target,
        "the group must change to the target group"
    );
    assert_eq!(
        after.permissions().mode() & 0o7777,
        0o2644,
        "the setgid bit must be restored after the chgrp cleared it"
    );
}

#[test]
#[ignore = "requires passwordless sudo"]
fn sudo_owner_and_group_change_to_root() {
    // a real uid+gid change needs privilege; this runs only under the sudo-gated CI job. an
    // unprivileged user can still unlink the resulting root-owned file from its own tempdir.
    let sudo_ok = std::process::Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !sudo_ok {
        eprintln!("Skipping test: passwordless sudo not available");
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f.txt");
    std::fs::write(&f, b"x").unwrap();
    let status = std::process::Command::new("sudo")
        .args([
            "-n",
            env!("CARGO_BIN_EXE_rchm"),
            "--owner",
            "0",
            "--group",
            "0",
        ])
        .arg(&f)
        .status()
        .expect("failed to run sudo rchm");
    assert!(status.success(), "sudo rchm should succeed");
    let after = std::fs::symlink_metadata(&f).unwrap();
    assert_eq!(after.uid(), 0, "owner must change to root");
    assert_eq!(after.gid(), 0, "group must change to root");
}

#[test]
#[ignore = "requires passwordless sudo"]
fn sudo_no_setid_does_not_create_root_setid_executable() {
    // this is the wrapper threat model: privileged chown must not restore attacker-set bits
    let sudo_ok = std::process::Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if !sudo_ok {
        eprintln!("Skipping test: passwordless sudo not available");
        return;
    }
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("payload");
    std::fs::write(&f, b"attacker-controlled").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o6755)).unwrap();
    let status = std::process::Command::new("sudo")
        .args([
            "-n",
            env!("CARGO_BIN_EXE_rchm"),
            "--no-setid",
            "--owner",
            "0",
        ])
        .arg(&f)
        .status()
        .expect("failed to run sudo rchm");
    assert!(status.success(), "sudo rchm should succeed");
    let after = std::fs::symlink_metadata(&f).unwrap();
    assert_eq!(after.uid(), 0, "owner must change to root");
    assert_eq!(
        after.permissions().mode() & 0o7777,
        0o755,
        "root-owned payload must not retain set-ID bits"
    );
}

#[test]
fn json_summary_is_one_object_with_exact_counters_and_stats() {
    let d = tempfile::tempdir().unwrap();
    let f = d.path().join("f");
    std::fs::write(&f, "x").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
    let output = rchm()
        .args(["--summary", "--output-format", "json", "--mode", "f:g+w"])
        .arg(d.path())
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let summary: serde_json::Value = serde_json::from_str(stdout.trim_end()).unwrap();
    assert_eq!(summary["files_changed"], 1);
    assert_eq!(summary["symlinks_changed"], 0);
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
    assert_eq!(mode_of(&f), 0o664);
}
