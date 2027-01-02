//! Reflink policy parsing and local data-copy behavior.

use assert_cmd::Command;

const REFLINK_POLICIES: [(&str, Option<&str>); 3] = [
    ("default", None),
    ("auto", Some("--reflink=auto")),
    ("never", Some("--reflink=never")),
];

async fn source_file(dir: &std::path::Path) -> std::path::PathBuf {
    static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
        std::sync::LazyLock::new(common::progress::Progress::new);
    let path = dir.join("source");
    common::filegen::write_file(&PROGRESS, path.clone(), 128 * 1024 + 17, 4096, 0)
        .await
        .unwrap();
    path
}

#[tokio::test]
async fn copies_file_with_default_auto_and_never_reflink_policies() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let expected = std::fs::read(&src).unwrap();
    for (name, policy_arg) in REFLINK_POLICIES {
        let dst = tmp.path().join(name);
        let mut cmd = Command::cargo_bin("rcp").unwrap();
        cmd.args(policy_arg).arg(&src).arg(&dst).assert().success();
        assert_eq!(std::fs::read(dst).unwrap(), expected);
    }
}

#[tokio::test]
async fn rejects_unsupported_reflink_policies_before_copying() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let dst = tmp.path().join("destination");
    for policy in ["always", "invalid"] {
        Command::cargo_bin("rcp")
            .unwrap()
            .arg(format!("--reflink={policy}"))
            .arg(&src)
            .arg(&dst)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("possible values: auto, never"));
        assert!(!dst.exists());
    }
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot provide strace")]
#[tokio::test]
async fn copies_without_copy_file_range_when_reflink_is_disabled() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let expected = std::fs::read(&src).unwrap();
    for (name, policy_arg) in REFLINK_POLICIES {
        let dst = tmp.path().join(name);
        let mut cmd = std::process::Command::new("strace");
        cmd.args(["-f", "-e", "trace=copy_file_range,preadv2,pwritev2"])
            .arg(assert_cmd::cargo::cargo_bin("rcp"))
            .arg("--no-cache=both");
        let output = cmd
            .args(policy_arg)
            .arg(&src)
            .arg(&dst)
            .output()
            .unwrap_or_else(|err| {
                panic!(
                    "cannot run strace: {err:#}. This test checks that disabling reflink bypasses \
                     copy_file_range in the worker threads; matching copied bytes cannot prove \
                     that. Install strace."
                )
            });
        let trace = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success(),
            "traced rcp with {name} reflink policy failed: {}\n{trace}",
            output.status
        );
        // the default and explicit auto runs prove that tracing sees the worker threads.
        assert_eq!(
            trace.contains("copy_file_range("),
            name != "never",
            "unexpected copy_file_range use with {name} reflink policy:\n{trace}"
        );
        if trace.lines().any(|line| {
            line.contains("copy_file_range(") && line.ends_with(&format!("= {}", expected.len()))
        }) {
            assert!(!trace.contains("preadv2("), "{trace}");
            assert!(!trace.contains("pwritev2("), "{trace}");
        }
        assert_eq!(std::fs::read(dst).unwrap(), expected);
    }
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot provide strace")]
#[tokio::test]
async fn no_cache_selects_only_the_requested_payload_syscalls() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let expected = std::fs::read(&src).unwrap();
    for (name, policy, read, write) in [
        ("default", None, false, false),
        ("none", Some("--no-cache=none"), false, false),
        ("read", Some("--no-cache=read"), true, false),
        ("write", Some("--no-cache=write"), false, true),
        ("both", Some("--no-cache=both"), true, true),
    ] {
        let dst = tmp.path().join(name);
        let output = std::process::Command::new("strace")
            .args([
                "-f",
                "-e",
                "trace=preadv2,pwritev2",
                "-e",
                "raw=preadv2,pwritev2",
            ])
            .arg(assert_cmd::cargo::cargo_bin("rcp"))
            .arg("--reflink=never")
            .args(policy)
            .arg(&src)
            .arg(&dst)
            .output()
            .unwrap();
        let trace = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{name}: {trace}");
        for (call, enabled) in [("preadv2(", read), ("pwritev2(", write)] {
            let calls = trace.lines().filter(|line| line.contains(call));
            assert_eq!(calls.clone().count() > 0, enabled, "{name}: {trace}");
            for line in calls {
                // raw flags work with strace versions that predate RWF_DONTCACHE
                assert!(line.contains(", 0x80)"), "{name}: {line}");
            }
        }
        assert_eq!(std::fs::read(dst).unwrap(), expected);
    }
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot provide strace")]
#[tokio::test]
async fn no_cache_retries_unsupported_hints_once_per_side_of_a_tree_and_preserves_io_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let tree = tmp.path().join("tree");
    let nested = tree.join("nested");
    std::fs::create_dir_all(&nested).unwrap();
    let src = source_file(&tree).await;
    let child = source_file(&nested).await;
    let expected = std::fs::read(&src).unwrap().repeat(17);
    std::fs::write(&src, &expected).unwrap();
    for (name, read, write, success) in [
        ("unsupported", "ENOSYS", "EOPNOTSUPP", true),
        ("denied", "EPERM", "EPERM", true),
        ("read_error", "EIO", "EOPNOTSUPP", false),
        ("write_error", "EOPNOTSUPP", "ENOSPC", false),
    ] {
        let dst = tmp.path().join(name);
        let output = std::process::Command::new("strace")
            .args(["-f", "-e", "trace=preadv2,pwritev2"])
            .arg(format!("--inject=preadv2:error={read}"))
            .arg(format!("--inject=pwritev2:error={write}"))
            .arg(assert_cmd::cargo::cargo_bin("rcp"))
            // serialize the files so there are no concurrent first attempts
            .args([
                "--reflink=never",
                "--no-cache=both",
                "--max-files-in-flight=1",
            ])
            .arg(if success { &tree } else { &src })
            .arg(&dst)
            .output()
            .unwrap();
        let trace = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.success(), success, "{name}: {trace}");
        assert_eq!(trace.matches("preadv2(").count(), 1, "{trace}");
        assert_eq!(
            trace.matches("pwritev2(").count(),
            usize::from(read != "EIO"),
            "{trace}"
        );
        if success {
            assert_eq!(std::fs::read(dst.join("source")).unwrap(), expected);
            assert_eq!(
                std::fs::read(dst.join("nested/source")).unwrap(),
                std::fs::read(&child).unwrap()
            );
        }
    }
}

#[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox cannot provide strace")]
#[tokio::test]
async fn copies_files_without_resetting_their_cursors() {
    static PROGRESS: std::sync::LazyLock<common::progress::Progress> =
        std::sync::LazyLock::new(common::progress::Progress::new);
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("source");
    let dst = tmp.path().join("destination");
    std::fs::create_dir(&src).unwrap();
    for i in 0..16 {
        common::filegen::write_file(&PROGRESS, src.join(format!("file-{i}")), 1024, 1024, 0)
            .await
            .unwrap();
    }
    let trace_path = tmp.path().join("syscalls");
    let output = std::process::Command::new("strace")
        .args(["-f", "-yy", "-e", "trace=lseek,copy_file_range", "-o"])
        .arg(&trace_path)
        .arg(assert_cmd::cargo::cargo_bin("rcp"))
        .arg(&src)
        .arg(&dst)
        .output()
        .unwrap_or_else(|err| panic!("cannot run strace: {err:#}. Install strace."));
    let trace = std::fs::read_to_string(trace_path).unwrap();
    assert!(
        output.status.success(),
        "traced rcp failed: {}\n{}\n{trace}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    // -yy identifies regular fixture fds, excluding unrelated directory/runtime seeks.
    // observing the worker's copy attempt proves that tracing includes its syscalls.
    assert!(
        trace.contains("copy_file_range("),
        "missing copy calls:\n{trace}"
    );
    assert!(
        trace.contains("/source/file-"),
        "missing fd paths:\n{trace}"
    );
    assert!(
        !trace.lines().any(|line| {
            line.contains("lseek(")
                && line.contains("SEEK_SET")
                && (line.contains("/source/file-") || line.contains("/destination/file-"))
        }),
        "copying regular files must not reset their cursors:\n{trace}"
    );
    for i in 0..16 {
        let name = format!("file-{i}");
        assert_eq!(
            std::fs::read(dst.join(&name)).unwrap(),
            std::fs::read(src.join(&name)).unwrap()
        );
    }
}

#[tokio::test]
async fn local_copy_handoff_policies_preserve_file_contents_and_mode() {
    use std::os::unix::fs::PermissionsExt as _;
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o751)).unwrap();
    let expected = std::fs::read(&src).unwrap();
    for (index, policy) in [None, Some("never"), Some("fresh")].into_iter().enumerate() {
        let dst = tmp.path().join(format!("handoff-{index}"));
        let mut cmd = Command::cargo_bin("rcp").unwrap();
        if let Some(policy) = policy {
            cmd.arg(format!("--local-copy-handoff={policy}"));
        }
        cmd.args(["--reflink=never", "--preserve-settings=all"])
            .arg(&src)
            .arg(&dst)
            .assert()
            .success();
        assert_eq!(std::fs::read(&dst).unwrap(), expected);
        assert_eq!(
            std::fs::metadata(&dst).unwrap().permissions().mode() & 0o7777,
            0o751
        );
    }
}

#[tokio::test]
async fn local_copy_handoff_rejects_unknown_policy_before_copying() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let dst = tmp.path().join("destination");
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--local-copy-handoff=always")
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(2)
        .stderr(predicates::str::contains("possible values: never, fresh"));
    assert!(!dst.exists());
}

/// The limits the tests ask for, with the bytes each must come to.
const RETENTION_LIMITS: [(Option<&str>, usize); 5] = [
    (None, 1024 * 1024),
    (Some("0"), 0),
    (Some("4KiB"), 4096),
    (Some("1MiB"), 1024 * 1024),
    (Some("16MiB"), 16 * 1024 * 1024),
];

#[tokio::test]
async fn copies_with_the_buffer_retention_limit_of_the_command_line() {
    let tmp = tempfile::tempdir().unwrap();
    // several files, so that a kept buffer is reused and a limit below the file size is exceeded
    let src = tmp.path().join("tree");
    std::fs::create_dir(&src).unwrap();
    let file = source_file(tmp.path()).await;
    for name in ["a", "b", "c"] {
        std::fs::copy(&file, src.join(name)).unwrap();
    }
    let expected = std::fs::read(&file).unwrap();
    for (index, (limit, bytes)) in RETENTION_LIMITS.into_iter().enumerate() {
        let dst = tmp.path().join(format!("kept-{index}"));
        let mut cmd = Command::cargo_bin("rcp").unwrap();
        if let Some(limit) = limit {
            cmd.arg(format!("--local-copy-buffer-retention-limit={limit}"));
        }
        let output = cmd
            .args(["-vv", "--reflink=never"])
            .arg(&src)
            .arg(&dst)
            .output()
            .unwrap();
        assert!(output.status.success(), "{limit:?}: {output:?}");
        // the settings the copy runs with are logged at debug level. the command line is logged
        // as well, with the same field in it, so only the settings line counts
        let stdout = String::from_utf8(output.stdout).unwrap();
        let settings = stdout
            .lines()
            .find(|line| line.contains("copy settings: Settings {"))
            .expect("the copy settings must be logged at debug level");
        assert!(
            settings.contains(&format!(
                "local_copy_buffer_retention_limit: BufferRetentionLimit({bytes})"
            )),
            "{limit:?}: {settings}"
        );
        for name in ["a", "b", "c"] {
            assert_eq!(
                std::fs::read(dst.join(name)).unwrap(),
                expected,
                "{limit:?} {name}"
            );
        }
    }
}

#[tokio::test]
async fn rejects_a_buffer_retention_limit_that_is_not_a_size_before_copying() {
    let tmp = tempfile::tempdir().unwrap();
    let src = source_file(tmp.path()).await;
    let dst = tmp.path().join("destination");
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--local-copy-buffer-retention-limit=plenty")
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(2)
        .stderr(predicates::str::contains(
            "--local-copy-buffer-retention-limit",
        ));
    assert!(!dst.exists());
}

fn run_rcp_sparse_case(args: &[&str], src: &std::path::Path, dst: &std::path::Path) -> String {
    let output = Command::cargo_bin("rcp")
        .unwrap()
        .args(args)
        .arg(src)
        .arg(dst)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn assert_copy_settings_contains(stdout: &str, expected: &str) {
    let settings = stdout
        .lines()
        .find(|line| line.contains("copy settings: Settings {"))
        .expect("the copy settings must be logged at debug level");
    assert!(
        settings.contains(expected),
        "expected {expected:?} in copy settings: {settings}"
    );
}

fn assert_sparse_allocation(dst: &std::path::Path, expected: &[u8], logical: u64, sparse: bool) {
    use std::os::unix::fs::MetadataExt as _;
    assert_eq!(std::fs::read(dst).unwrap(), expected);
    let probe =
        common::copy_data::probe_initial_sparse_extent(&std::fs::File::open(dst).unwrap(), logical)
            .unwrap();
    if sparse {
        assert!(std::fs::metadata(dst).unwrap().blocks() * 512 < 6 * 1024 * 1024);
        assert!(matches!(
            probe,
            common::copy_data::InitialSparseProbe::Sparse(_)
        ));
    } else {
        assert_eq!(probe, common::copy_data::InitialSparseProbe::Dense);
    }
}

#[test]
fn sparse_cli_policies_control_local_userspace_allocation() {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    let tmp = tempfile::tempdir().unwrap();
    let logical: u64 = 8 * 1024 * 1024;
    // sparse fixture leaving 2 MiB-aligned holes even on THP tmpfs
    let sparse_src = tmp.path().join("sparse.bin");
    {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&sparse_src)
            .unwrap();
        file.set_len(logical).unwrap();
        file.write_all_at(b"HEAD", 0).unwrap();
        file.write_all_at(b"TAIL", 4 * 1024 * 1024).unwrap();
        file.sync_all().unwrap();
    }
    let sparse_expected = std::fs::read(&sparse_src).unwrap();
    // dense zero-filled fixture
    let dense_zeros_src = tmp.path().join("dense_zeros.bin");
    let mut dense_zeros = vec![0u8; usize::try_from(logical).unwrap()];
    dense_zeros[..4].copy_from_slice(b"ZERO");
    dense_zeros[4 * 1024 * 1024..4 * 1024 * 1024 + 4].copy_from_slice(b"MID!");
    {
        let mut file = std::fs::File::create(&dense_zeros_src).unwrap();
        file.write_all(&dense_zeros).unwrap();
        file.sync_all().unwrap();
    }
    // --sparse=auto preserves holes under --reflink=never
    let dst_auto = tmp.path().join("dst_auto");
    run_rcp_sparse_case(
        &["--reflink=never", "--sparse=auto"],
        &sparse_src,
        &dst_auto,
    );
    assert_sparse_allocation(&dst_auto, &sparse_expected, logical, true);
    // --sparse-min-size above the file size causes --sparse=auto to skip hole probing and copy densely
    let dst_min_size = tmp.path().join("dst_min_size");
    let min_size_stdout = run_rcp_sparse_case(
        &[
            "-vv",
            "--reflink=never",
            "--sparse=auto",
            "--sparse-min-size=16MiB",
        ],
        &sparse_src,
        &dst_min_size,
    );
    assert_copy_settings_contains(&min_size_stdout, "sparse: Auto(SparseMinSize(16777216))");
    assert_sparse_allocation(&dst_min_size, &sparse_expected, logical, false);
    // --sparse=never writes holes densely under --reflink=never
    let dst_never = tmp.path().join("dst_never");
    run_rcp_sparse_case(
        &["--reflink=never", "--sparse=never"],
        &sparse_src,
        &dst_never,
    );
    assert_sparse_allocation(&dst_never, &sparse_expected, logical, false);
    // --sparse=always punches holes in dense zero blocks under --reflink=never
    let dst_always = tmp.path().join("dst_always");
    run_rcp_sparse_case(
        &["--reflink=never", "--sparse=always"],
        &dense_zeros_src,
        &dst_always,
    );
    assert_sparse_allocation(&dst_always, &dense_zeros, logical, true);
    // --sparse-zero-block-size overrides the zero-scan granularity independently of I/O chunking
    let dst_always_64k = tmp.path().join("dst_always_64k");
    let stdout = run_rcp_sparse_case(
        &[
            "-vv",
            "--reflink=never",
            "--sparse=always",
            "--sparse-zero-block-size=64KiB",
        ],
        &dense_zeros_src,
        &dst_always_64k,
    );
    assert_copy_settings_contains(&stdout, "sparse: Always(SparseZeroBlockSize(65536))");
    assert_sparse_allocation(&dst_always_64k, &dense_zeros, logical, true);
}

#[test]
fn rejects_unsupported_sparse_policy_before_copying() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::write(&src, b"hello").unwrap();
    Command::cargo_bin("rcp")
        .unwrap()
        .arg("--sparse=sometimes")
        .arg(&src)
        .arg(&dst)
        .assert()
        .code(2)
        .stderr(predicates::str::contains(
            "possible values: auto, always, never",
        ));
    assert!(!dst.exists());
}

#[test]
fn rejects_invalid_sparse_tuning_sizes_before_copying() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::write(&src, b"hello").unwrap();
    for bad in ["0", "0KiB", "plenty"] {
        Command::cargo_bin("rcp")
            .unwrap()
            .arg(format!("--sparse-zero-block-size={bad}"))
            .arg(&src)
            .arg(&dst)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("--sparse-zero-block-size"));
        assert!(!dst.exists(), "invalid value {bad:?} must not copy");
    }
    for bad in ["-1", "plenty", "1 mile"] {
        Command::cargo_bin("rcp")
            .unwrap()
            .arg(format!("--sparse-min-size={bad}"))
            .arg(&src)
            .arg(&dst)
            .assert()
            .code(2)
            .stderr(predicates::str::contains("--sparse-min-size"));
        assert!(!dst.exists(), "invalid value {bad:?} must not copy");
    }
}
