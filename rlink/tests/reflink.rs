//! Reflink policy parsing and copying changed files during updates.

use assert_cmd::Command;
use std::os::unix::fs::MetadataExt;

const REFLINK_POLICIES: [(&str, Option<&str>); 3] = [
    ("default", None),
    ("auto", Some("--reflink=auto")),
    ("never", Some("--reflink=never")),
];

async fn update_tree(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
        std::sync::LazyLock::new(common::progress::Progress::new);
    let src = dir.join("source");
    let update = dir.join("update");
    for root in [&src, &update] {
        std::fs::create_dir(root).unwrap();
        common::filegen::write_file(&PROGRESS, root.join("unchanged"), 4096, 4096, 0)
            .await
            .unwrap();
    }
    common::filegen::write_file(&PROGRESS, src.join("changed"), 4096, 4096, 0)
        .await
        .unwrap();
    common::filegen::write_file(&PROGRESS, update.join("changed"), 128 * 1024 + 17, 4096, 0)
        .await
        .unwrap();
    (src, update)
}

fn update_command(
    src: &std::path::Path,
    update: &std::path::Path,
    dst: &std::path::Path,
    policy_arg: Option<&str>,
) -> std::process::Command {
    let mut cmd = std::process::Command::new(assert_cmd::cargo::cargo_bin("rlink"));
    cmd.args(policy_arg)
        .args(["--update-compare=size", "--update"])
        .arg(update)
        .arg(src)
        .arg(dst);
    cmd
}

fn inode(path: &std::path::Path) -> (u64, u64) {
    let metadata = std::fs::metadata(path).unwrap();
    (metadata.dev(), metadata.ino())
}

fn assert_updated_tree(src: &std::path::Path, update: &std::path::Path, dst: &std::path::Path) {
    assert_eq!(
        std::fs::read(dst.join("changed")).unwrap(),
        std::fs::read(update.join("changed")).unwrap()
    );
    assert_ne!(inode(&dst.join("changed")), inode(&src.join("changed")));
    assert_ne!(inode(&dst.join("changed")), inode(&update.join("changed")));
    assert_eq!(inode(&dst.join("unchanged")), inode(&src.join("unchanged")));
}

#[tokio::test]
async fn copies_changed_files_and_links_unchanged_files_with_each_reflink_policy() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    for (name, policy_arg) in REFLINK_POLICIES {
        let dst = tmp.path().join(name);
        Command::from_std(update_command(&src, &update, &dst, policy_arg))
            .assert()
            .success();
        assert_updated_tree(&src, &update, &dst);
    }
}

#[tokio::test]
async fn rejects_unsupported_reflink_policies_before_updating() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    let dst = tmp.path().join("destination");
    for policy_arg in ["--reflink=always", "--reflink=invalid"] {
        Command::from_std(update_command(&src, &update, &dst, Some(policy_arg)))
            .assert()
            .code(2)
            .stderr(predicates::str::contains("possible values: auto, never"));
        assert!(!dst.exists());
    }
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot provide strace")]
#[tokio::test]
async fn copies_updates_without_copy_file_range_when_reflink_is_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    for (name, policy_arg) in REFLINK_POLICIES {
        let dst = tmp.path().join(name);
        let cmd = update_command(&src, &update, &dst, policy_arg);
        let output = std::process::Command::new("strace")
            .args(["-f", "-e", "trace=copy_file_range,preadv2,pwritev2"])
            .arg(cmd.get_program())
            .arg("--no-cache=write")
            .args(cmd.get_args())
            .output()
            .unwrap_or_else(|err| {
                panic!(
                    "cannot run strace: {err:#}. This test checks that disabling reflink bypasses \
                     copy_file_range in the update worker threads; matching copied bytes cannot \
                     prove that. Install strace."
                )
            });
        let trace = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "traced rlink with {name} reflink policy failed: {}\n{trace}",
            output.status
        );
        // the default and explicit auto runs prove that tracing sees the worker threads.
        assert_eq!(
            trace.contains("copy_file_range("),
            name != "never",
            "unexpected copy_file_range use with {name} reflink policy:\n{trace}"
        );
        if name == "never" {
            assert!(trace.contains("pwritev2("), "{trace}");
            assert!(!trace.contains("preadv2("), "{trace}");
        }
        assert_updated_tree(&src, &update, &dst);
    }
}

#[tokio::test]
async fn local_copy_handoff_policies_keep_update_copy_and_hard_link_selection() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    for (index, policy) in [None, Some("never"), Some("fresh")].into_iter().enumerate() {
        let dst = tmp.path().join(format!("handoff-{index}"));
        let mut cmd = update_command(&src, &update, &dst, Some("--reflink=never"));
        if let Some(policy) = policy {
            cmd.arg(format!("--local-copy-handoff={policy}"));
        }
        Command::from_std(cmd).assert().success();
        assert_updated_tree(&src, &update, &dst);
    }
}

#[tokio::test]
async fn local_copy_handoff_rejects_unknown_policy_before_updating() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    let dst = tmp.path().join("destination");
    Command::from_std(update_command(
        &src,
        &update,
        &dst,
        Some("--local-copy-handoff=always"),
    ))
    .assert()
    .code(2)
    .stderr(predicates::str::contains("possible values: never, fresh"));
    assert!(!dst.exists());
}

#[tokio::test]
async fn copies_updates_with_the_buffer_retention_limit_of_the_command_line() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    for (index, (limit, bytes)) in [
        (None, 1024 * 1024),
        (Some("0"), 0),
        (Some("4KiB"), 4096),
        (Some("16MiB"), 16 * 1024 * 1024),
    ]
    .into_iter()
    .enumerate()
    {
        let dst = tmp.path().join(format!("kept-{index}"));
        let mut cmd = update_command(&src, &update, &dst, Some("--reflink=never"));
        if let Some(limit) = limit {
            cmd.arg(format!("--local-copy-buffer-retention-limit={limit}"));
        }
        let output = cmd.arg("-vv").output().unwrap();
        assert!(output.status.success(), "{limit:?}: {output:?}");
        // the settings the update runs with are logged at debug level; only that line counts
        let stdout = String::from_utf8(output.stdout).unwrap();
        let settings = stdout
            .lines()
            .find(|line| line.contains("link settings: Settings {"))
            .expect("the link settings must be logged at debug level");
        assert!(
            settings.contains(&format!(
                "local_copy_buffer_retention_limit: BufferRetentionLimit({bytes})"
            )),
            "{limit:?}: {settings}"
        );
        assert_updated_tree(&src, &update, &dst);
    }
}

#[tokio::test]
async fn rejects_a_buffer_retention_limit_that_is_not_a_size_before_updating() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    let dst = tmp.path().join("destination");
    Command::from_std(update_command(
        &src,
        &update,
        &dst,
        Some("--local-copy-buffer-retention-limit=plenty"),
    ))
    .assert()
    .code(2)
    .stderr(predicates::str::contains(
        "--local-copy-buffer-retention-limit",
    ));
    assert!(!dst.exists());
}

fn prepare_sparse_update_fixture(
    root: &std::path::Path,
    logical_len: usize,
) -> (std::path::PathBuf, std::path::PathBuf, Vec<u8>, Vec<u8>) {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    let logical = logical_len as u64;
    let src = root.join("src");
    let update = root.join("update");
    std::fs::create_dir(&src).unwrap();
    std::fs::create_dir(&update).unwrap();
    // unchanged file stays hard-linked across all sparse modes
    std::fs::write(src.join("unchanged"), b"same-size-content").unwrap();
    std::fs::write(update.join("unchanged"), b"same-size-content").unwrap();
    // changed sparse file in update (size differs from src so --update-compare=size copies it)
    std::fs::write(src.join("sparse.bin"), b"old").unwrap();
    {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(update.join("sparse.bin"))
            .unwrap();
        file.set_len(logical).unwrap();
        file.write_all_at(b"HEAD", 0).unwrap();
        file.write_all_at(b"TAIL", 4 * 1024 * 1024).unwrap();
        file.sync_all().unwrap();
    }
    let sparse_expected = std::fs::read(update.join("sparse.bin")).unwrap();
    // changed dense zero-filled file in update
    std::fs::write(src.join("dense_zeros.bin"), b"old").unwrap();
    let mut dense_zeros = vec![0u8; logical_len];
    dense_zeros[..4].copy_from_slice(b"ZERO");
    dense_zeros[4 * 1024 * 1024..4 * 1024 * 1024 + 4].copy_from_slice(b"MID!");
    {
        let mut file = std::fs::File::create(update.join("dense_zeros.bin")).unwrap();
        file.write_all(&dense_zeros).unwrap();
        file.sync_all().unwrap();
    }
    (src, update, sparse_expected, dense_zeros)
}

fn probe_sparse_file(
    path: &std::path::Path,
    logical: u64,
) -> common::copy_data::InitialSparseProbe {
    common::copy_data::probe_initial_sparse_extent(&std::fs::File::open(path).unwrap(), logical)
        .unwrap()
}

#[test]
fn sparse_cli_policies_control_update_copy_allocation() {
    let tmp = tempfile::tempdir().unwrap();
    let logical_len: usize = 8 * 1024 * 1024;
    let logical = logical_len as u64;
    let (src, update, sparse_expected, dense_zeros) =
        prepare_sparse_update_fixture(tmp.path(), logical_len);
    // 1. default (--sparse=auto) preserves holes on sparse.bin
    let dst_auto = tmp.path().join("dst_auto");
    Command::from_std(update_command(
        &src,
        &update,
        &dst_auto,
        Some("--reflink=never"),
    ))
    .assert()
    .success();
    assert_eq!(
        inode(&dst_auto.join("unchanged")),
        inode(&src.join("unchanged"))
    );
    assert_eq!(
        std::fs::read(dst_auto.join("sparse.bin")).unwrap(),
        sparse_expected
    );
    assert!(matches!(
        probe_sparse_file(&dst_auto.join("sparse.bin"), logical),
        common::copy_data::InitialSparseProbe::Sparse(_)
    ));
    // 2. --sparse=auto --sparse-min-size=16MiB skips hole probing and copies 8 MiB densely
    let dst_min_size = tmp.path().join("dst_min_size");
    let mut cmd = update_command(&src, &update, &dst_min_size, Some("--reflink=never"));
    let output = cmd
        .args(["-vv", "--sparse=auto", "--sparse-min-size=16MiB"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let settings = stdout
        .lines()
        .find(|line| line.contains("link settings: Settings {"))
        .expect("the link settings must be logged at debug level");
    assert!(
        settings.contains("sparse: Auto(SparseMinSize(16777216))"),
        "expected configured sparse min size in settings: {settings}"
    );
    assert_eq!(
        std::fs::read(dst_min_size.join("sparse.bin")).unwrap(),
        sparse_expected
    );
    assert_eq!(
        probe_sparse_file(&dst_min_size.join("sparse.bin"), logical),
        common::copy_data::InitialSparseProbe::Dense
    );
    // 3. --sparse=never copies sparse.bin densely
    let dst_never = tmp.path().join("dst_never");
    let mut cmd = update_command(&src, &update, &dst_never, Some("--reflink=never"));
    cmd.arg("--sparse=never");
    Command::from_std(cmd).assert().success();
    assert_eq!(
        std::fs::read(dst_never.join("sparse.bin")).unwrap(),
        sparse_expected
    );
    assert_eq!(
        probe_sparse_file(&dst_never.join("sparse.bin"), logical),
        common::copy_data::InitialSparseProbe::Dense
    );
    // 4. --sparse=always --sparse-zero-block-size=64KiB punches holes in dense_zeros.bin
    let dst_always = tmp.path().join("dst_always");
    let mut cmd = update_command(&src, &update, &dst_always, Some("--reflink=never"));
    let output = cmd
        .args(["-vv", "--sparse=always", "--sparse-zero-block-size=64KiB"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let settings = stdout
        .lines()
        .find(|line| line.contains("link settings: Settings {"))
        .expect("the link settings must be logged at debug level");
    assert!(
        settings.contains("sparse: Always(SparseZeroBlockSize(65536))"),
        "expected configured sparse zero block size in settings: {settings}"
    );
    assert_eq!(
        std::fs::read(dst_always.join("dense_zeros.bin")).unwrap(),
        dense_zeros
    );
    assert!(matches!(
        probe_sparse_file(&dst_always.join("dense_zeros.bin"), logical),
        common::copy_data::InitialSparseProbe::Sparse(_)
    ));
}

#[tokio::test]
async fn rejects_invalid_sparse_options_before_updating() {
    let tmp = tempfile::tempdir().unwrap();
    let (src, update) = update_tree(tmp.path()).await;
    let dst = tmp.path().join("destination");
    Command::from_std(update_command(
        &src,
        &update,
        &dst,
        Some("--sparse=sometimes"),
    ))
    .assert()
    .code(2)
    .stderr(predicates::str::contains(
        "possible values: auto, always, never",
    ));
    assert!(!dst.exists());
    for (flag, bad) in [
        ("--sparse-zero-block-size", "0"),
        ("--sparse-zero-block-size", "plenty"),
        ("--sparse-min-size", "-1"),
        ("--sparse-min-size", "plenty"),
    ] {
        Command::from_std(update_command(
            &src,
            &update,
            &dst,
            Some(&format!("{flag}={bad}")),
        ))
        .assert()
        .code(2)
        .stderr(predicates::str::contains(flag));
        assert!(!dst.exists());
    }
}
