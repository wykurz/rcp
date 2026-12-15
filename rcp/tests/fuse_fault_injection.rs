//! Programmable FUSE syscall fault-injection suite across `rcp` (local and remote), `rrm`,
//! `rlink`, `rcmp`, `rchm`, and `filegen`.
//!
//! Each test spawns its own short-lived disposable `rcp_test_fuse` mount with `--direct-io`
//! (preventing page-cache coalescing from hiding exact offsets or short I/O) and declarative
//! fault rules, asserts positively that the intended FUSE fault rule fired, and checks error
//! propagation, summary accounting, and on-disk state through the mount's backing directory.
//! File accounting traces pair those filesystem observations with the master's returned summary.
//! Their per-file records describe the completed copy and can be replayed in any file order.
//! The delete retry trace records unlinks in order and snapshots the backing files after each run.
//!
//! All tests are `#[ignore]` so ordinary `just test`, Nix sandboxes, and Depot runs without
//! `fuse3` are unaffected; run with:
//!
//! ```bash
//! just test-fuse-faults
//! ```

use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
use std::path::Path;
use std::sync::LazyLock;

use common::{chmod, cmp, copy, copy_data, filecmp, filegen, link, preserve, progress, rm};

#[path = "../../common/tests/support/fuse_faults.rs"]
mod fuse_faults;
use fuse_faults::{FaultFuseMount, FaultRule};

#[path = "support/local_rcpd.rs"]
mod local_rcpd;
use local_rcpd::{RemoteCopyOptions, run_remote_copy, run_remote_copy_with_options};

#[path = "support/tla_trace_output.rs"]
mod tla_trace_output;

#[path = "support/fuse_delete_retry.rs"]
mod delete_retry;

static PROGRESS: LazyLock<progress::Progress> = LazyLock::new(progress::Progress::new);

fn has_os_error(error: &anyhow::Error, expected: i32) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| io_err.raw_os_error() == Some(expected))
    })
}

fn default_compare_settings() -> filecmp::MetadataCmpSettings {
    filecmp::MetadataCmpSettings {
        size: true,
        mtime: true,
        ..Default::default()
    }
}

fn default_copy_settings() -> copy::Settings {
    copy::Settings {
        reflink: copy_data::ReflinkMode::Auto,
        sparse: copy_data::SparsePolicy::default(),
        local_copy_handoff: copy::LocalCopyHandoff::default(),
        local_copy_buffer_retention_limit: copy_data::BufferRetentionLimit::default(),
        dereference: false,
        fail_early: false,
        overwrite: false,
        overwrite_compare: default_compare_settings(),
        overwrite_filter: None,
        ignore_existing: false,
        chunk_size: 0,
        skip_specials: false,
        remote_copy_buffer_size: 0,
        filter: None,
        dry_run: None,
        delete: None,
    }
}

fn default_rm_settings(fail_early: bool) -> rm::Settings {
    rm::Settings {
        fail_early,
        filter: None,
        time_filter: None,
        dry_run: None,
    }
}

fn default_link_settings(fail_early: bool, overwrite: bool) -> link::Settings {
    let mut copy_settings = default_copy_settings();
    copy_settings.fail_early = fail_early;
    copy_settings.overwrite = overwrite;
    link::Settings {
        copy_settings,
        update_compare: default_compare_settings(),
        update_exclusive: false,
        preserve: preserve::preserve_none(),
        filter: None,
        dry_run: None,
    }
}

fn default_cmp_settings(fail_early: bool) -> cmp::Settings {
    cmp::Settings {
        fail_early,
        exit_early: false,
        expand_missing: false,
        is_subset: false,
        compare: enum_map::enum_map! {
            _ => default_compare_settings(),
        },
        filter: None,
        chunk_size: 0,
    }
}

fn file_mode_chmod_settings(mode: u32, fail_early: bool) -> chmod::Settings {
    chmod::Settings {
        mode: chmod::ModeProgram {
            file: Some(chmod::ModeSpec::Octal(mode)),
            dir: None,
        },
        owner: chmod::OwnerProgram::default(),
        group: chmod::OwnerProgram::default(),
        no_setid: false,
        fail_early,
        defer_dir_changes: false,
        filter: None,
        time_filter: None,
        dry_run: None,
    }
}

fn patterned_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31)).wrapping_add(i / 251)) as u8)
        .collect()
}

fn build_runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?)
}

const EIO_DIAGNOSTICS: &[&str] = &["I/O error", "Input/output error", "os error 5"];
const ENOSPC_DIAGNOSTICS: &[&str] = &["No space left on device", "os error 28"];

fn assert_remote_error_contains(err: &anyhow::Error, expected_substrings: &[&str]) {
    let rendered = format!("{err:#}");
    assert!(
        expected_substrings.iter().any(|s| rendered.contains(s)),
        "expected one of {expected_substrings:?} in remote error, got: {rendered}"
    );
}

fn remote_error_summary(err: &anyhow::Error) -> copy::Summary {
    err.downcast_ref::<copy::Error>()
        .unwrap_or_else(|| panic!("expected remote error to wrap copy::Error, got: {err:#}"))
        .summary
}

fn write_mode_file(path: &Path, data: &[u8], mode: u32) -> std::io::Result<()> {
    std::fs::write(path, data)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

// ── Group 1: Checked close(2) (FUSE_FLUSH) ────────────────────────────────────

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn remote_file_accounting_matches_fuse_results() -> anyhow::Result<()> {
    use serde_json::json;

    fn observed_errno(hits: &[fuse_faults::FaultHit], path: &str, op: &str) -> Option<i32> {
        let mut calls = hits.iter().filter(|hit| hit.path == path && hit.op == op);
        let first = calls
            .next()
            .unwrap_or_else(|| panic!("missing {op} on {path} in {hits:?}"));
        assert!(
            calls.all(|hit| hit.errno == first.errno),
            "inconsistent {op} on {path}"
        );
        first.errno
    }

    let tmp = tempfile::tempdir()?;
    let inputs: [(&str, &[u8]); 2] = [
        ("bad.bin", b"fully written before the injected fault"),
        ("good.txt", b"healthy sibling"),
    ];
    let mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    for (name, bytes) in inputs {
        let path = tmp.path().join(name);
        std::fs::write(&path, bytes)?;
        filetime::set_file_mtime(path, mtime)?;
    }
    let mut preserve = preserve::preserve_none();
    preserve.file.user_and_time.time = true;
    let runtime = build_runtime()?;
    for (scenario, metadata_error, close_error) in [
        ("metadata_failure", true, false),
        ("close_failure", false, true),
        ("metadata_and_close_failure", true, true),
    ] {
        let mut mount = FaultFuseMount::builder();
        if metadata_error {
            mount = mount.rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/bad.bin")
                    .setattr_kind("time"),
            );
        }
        if close_error {
            mount = mount.rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("dst/bad.bin")
                    .writable_only(),
            );
        }
        // the first matching rule wins; record every other file's time update and writable close
        let fuse = mount
            .rule(
                FaultRule::observe("setattr")
                    .path_prefix("dst/")
                    .setattr_kind("time"),
            )
            .rule(
                FaultRule::observe("flush")
                    .path_prefix("dst/")
                    .writable_only(),
            )
            .mount()?;
        let outcome = runtime.block_on(run_remote_copy(
            tmp.path(),
            &fuse.path().join("dst"),
            false,
            false,
            preserve,
        ))?;
        let summary = match &outcome.result {
            Ok(summary) => *summary,
            Err(err) => remote_error_summary(err),
        };

        let hits = fuse.fault_hits();
        let mut files = std::collections::BTreeMap::new();
        let mut events = Vec::new();
        let mut closed_files = 0;
        let mut closed_bytes = 0;
        for (name, payload) in inputs {
            let path = format!("dst/{name}");
            let backing = fuse.backing().join(&path);
            assert_eq!(std::fs::read(&backing)?, payload, "{scenario}: {name}");
            let metadata_errno = observed_errno(&hits, &path, "setattr");
            let close_errno = observed_errno(&hits, &path, "flush");
            assert_eq!(
                metadata_errno,
                (name == "bad.bin" && metadata_error).then_some(libc::EIO),
                "{scenario}: {name}"
            );
            assert_eq!(
                close_errno,
                (name == "bad.bin" && close_error).then_some(libc::ENOSPC),
                "{scenario}: {name}"
            );
            assert_eq!(
                filetime::FileTime::from_last_modification_time(&std::fs::metadata(&backing)?)
                    == mtime,
                metadata_errno.is_none(),
                "{scenario}: {name}"
            );
            if close_errno.is_none() {
                closed_files += 1;
                closed_bytes += payload.len() as u64;
            }
            files.insert(name, payload.len());
            events.push(json!({
                "op": "FileResult",
                "file": name,
                "metadata_ok": metadata_errno.is_none(),
                "close_ok": close_errno.is_none(),
            }));
        }
        events.push(json!({
            "op": "CopyResult",
            "ok": outcome.result.is_ok(),
            "files_copied": summary.files_copied,
            "bytes_copied": summary.bytes_copied,
        }));
        tla_trace_output::write_trace_if_enabled(
            "file-accounting",
            scenario,
            &json!({
                "spec": "FileAccounting",
                "scenario": scenario,
                "fault_file": "bad.bin",
                "files": files,
                "events": events,
            }),
        );
        assert!(outcome.result.is_err(), "{scenario}");
        assert_eq!(summary.files_copied, closed_files, "{scenario}");
        assert_eq!(summary.bytes_copied, closed_bytes, "{scenario}");
    }
    Ok(())
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_and_eio_local_copy_fails_and_does_not_count_file() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        std::fs::write(src_dir.path().join("bad.bin"), patterned_bytes(32 * 1024))?;
        std::fs::write(src_dir.path().join("good.txt"), b"healthy sibling")?;
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("dst/bad.bin")
                    .writable_only(),
            )
            .mount()?;
        let dst = fuse.path().join("dst");
        let err = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &dst,
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("close(2) ENOSPC on bad.bin must fail local copy");
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected ENOSPC in error chain, got: {:#}",
            err.source
        );
        let rendered = format!("{:#}", err.source);
        assert!(
            rendered.contains("failed closing"),
            "expected close-specific diagnostic, got: {rendered}"
        );
        // only good.txt succeeded; bad.bin must not be counted
        assert_eq!(err.summary.files_copied, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::read(fuse.backing().join("dst/good.txt"))?,
            b"healthy sibling"
        );
        // failed file stays on disk (no unsafe by-name unlink after close)
        assert!(fuse.backing().join("dst/bad.bin").exists());
        // fail-early single-file EIO on close(2)
        let single_src = tempfile::tempdir()?;
        std::fs::write(single_src.path().join("only.bin"), b"payload")?;
        let fuse_eio = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::EIO)
                    .path("out/only.bin")
                    .writable_only(),
            )
            .mount()?;
        let mut settings = default_copy_settings();
        settings.fail_early = true;
        let err_eio = copy::copy(
            &PROGRESS,
            single_src.path(),
            &fuse_eio.path().join("out"),
            &settings,
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("close(2) EIO must fail local copy");
        fuse_eio.assert_errno_hit("flush", libc::EIO);
        assert!(has_os_error(&err_eio.source, libc::EIO));
        assert_eq!(err_eio.summary.files_copied, 0, "{:?}", err_eio.summary);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_combined_with_metadata_error_keeps_close_primary_and_uncounted()
-> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        write_mode_file(&src_dir.path().join("both.bin"), b"important bytes", 0o644)?;
        // inject BOTH setattr(time) EIO and writable flush ENOSPC on the same destination file
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/both.bin")
                    .setattr_kind("time"),
            )
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("dst/both.bin")
                    .writable_only(),
            )
            .mount()?;
        let preserve_times = preserve::Settings {
            file: preserve::FileSettings {
                user_and_time: preserve::UserAndTimeSettings {
                    uid: false,
                    gid: false,
                    time: true,
                },
                mode_mask: 0o7777,
                acl: false,
            },
            ..preserve::preserve_none()
        };
        let err = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse.path().join("dst"),
            &default_copy_settings(),
            &preserve_times,
            false,
        )
        .await
        .expect_err("combined metadata + close failure must fail");
        fuse.assert_errno_hit("setattr", libc::EIO);
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        // close(2) error must remain the primary OS error in the chain
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected primary ENOSPC close error, got: {:#}",
            err.source
        );
        let rendered = format!("{:#}", err.source);
        assert!(
            rendered.contains("failed closing") && rendered.contains("metadata error"),
            "expected combined close+metadata context, got: {rendered}"
        );
        assert_eq!(err.summary.files_copied, 0, "{:?}", err.summary);
        // remote copy must likewise treat MetadataAndClose as bytes_committed() == false
        let fuse_remote = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/both.bin")
                    .setattr_kind("time"),
            )
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("dst/both.bin")
                    .writable_only(),
            )
            .mount()?;
        let outcome = run_remote_copy(
            src_dir.path(),
            &fuse_remote.path().join("dst"),
            false,
            false,
            preserve_times,
        )
        .await?;
        let remote_err = outcome
            .result
            .expect_err("remote combined metadata + close failure must fail");
        fuse_remote.assert_errno_hit("setattr", libc::EIO);
        fuse_remote.assert_errno_hit("flush", libc::ENOSPC);
        assert_remote_error_contains(&remote_err, ENOSPC_DIAGNOSTICS);
        assert_remote_error_contains(&remote_err, &["failed closing"]);
        assert_remote_error_contains(&remote_err, &["metadata error"]);
        assert_eq!(remote_error_summary(&remote_err).files_copied, 0);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn metadata_only_error_counts_committed_file_in_remote_copy_unlike_close_error()
-> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        write_mode_file(&src_dir.path().join("meta.bin"), b"committed bytes", 0o644)?;
        let preserve_times = preserve::Settings {
            file: preserve::FileSettings {
                user_and_time: preserve::UserAndTimeSettings {
                    uid: false,
                    gid: false,
                    time: true,
                },
                mode_mask: 0o7777,
                acl: false,
            },
            ..preserve::preserve_none()
        };
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/meta.bin")
                    .setattr_kind("time"),
            )
            .mount()?;
        let outcome = run_remote_copy(
            src_dir.path(),
            &fuse.path().join("dst"),
            false,
            false,
            preserve_times,
        )
        .await?;
        let remote_err = outcome
            .result
            .expect_err("metadata-only EIO must fail remote copy");
        fuse.assert_errno_hit("setattr", libc::EIO);
        let rendered = format!("{remote_err:#}");
        assert!(
            rendered.contains("failed setting metadata") && !rendered.contains("failed closing"),
            "expected metadata-only diagnostic, got: {rendered}"
        );
        // bytes were written and close(2) succeeded, so remote summary keeps the committed file count
        assert_eq!(remote_error_summary(&remote_err).files_copied, 1);
        assert_eq!(
            std::fs::read(fuse.backing().join("dst/meta.bin"))?,
            b"committed bytes"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_and_eio_remote_copy_fails_and_leaves_file_uncounted() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        std::fs::write(src_dir.path().join("bad.bin"), patterned_bytes(64 * 1024))?;
        std::fs::write(src_dir.path().join("good.txt"), b"remote sibling ok")?;
        // collect-errors mode: bad.bin fails on close(2) ENOSPC while good.txt succeeds
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("dst/bad.bin")
                    .writable_only(),
            )
            .mount()?;
        let outcome = run_remote_copy(
            src_dir.path(),
            &fuse.path().join("dst"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let err = outcome
            .result
            .expect_err("remote close(2) ENOSPC must fail");
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        assert_remote_error_contains(&err, ENOSPC_DIAGNOSTICS);
        assert_remote_error_contains(&err, &["failed closing"]);
        assert_eq!(remote_error_summary(&err).files_copied, 1);
        assert_eq!(
            std::fs::read(fuse.backing().join("dst/good.txt"))?,
            b"remote sibling ok"
        );
        // fail-early mode on single file with close(2) EIO
        let single_src = tempfile::tempdir()?;
        std::fs::write(single_src.path().join("only.bin"), b"remote eio payload")?;
        let fuse_eio = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::EIO)
                    .path("dst/only.bin")
                    .writable_only(),
            )
            .mount()?;
        let outcome_eio = run_remote_copy(
            single_src.path(),
            &fuse_eio.path().join("dst"),
            true,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let err_eio = outcome_eio
            .result
            .expect_err("remote fail-early close(2) EIO must fail");
        fuse_eio.assert_errno_hit("flush", libc::EIO);
        assert_remote_error_contains(&err_eio, EIO_DIAGNOSTICS);
        assert_remote_error_contains(&err_eio, &["failed closing"]);
        assert_eq!(remote_error_summary(&err_eio).files_copied, 0);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_rlink_update_copy_fails_and_leaves_file_uncounted() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let update_dir = tempfile::tempdir()?;
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("next/updated.bin")
                    .writable_only(),
            )
            .mount()?;
        let backing_prev = fuse.backing().join("prev");
        std::fs::create_dir(&backing_prev)?;
        let mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        std::fs::write(backing_prev.join("same.txt"), b"unchanged")?;
        std::fs::write(update_dir.path().join("same.txt"), b"unchanged")?;
        filetime::set_file_mtime(backing_prev.join("same.txt"), mtime)?;
        filetime::set_file_mtime(update_dir.path().join("same.txt"), mtime)?;
        std::fs::write(backing_prev.join("updated.bin"), b"old")?;
        std::fs::write(
            update_dir.path().join("updated.bin"),
            patterned_bytes(16 * 1024),
        )?;
        let err = link::link(
            &PROGRESS,
            fuse.path(),
            &fuse.path().join("prev"),
            &fuse.path().join("next"),
            &Some(update_dir.path().to_path_buf()),
            &default_link_settings(false, false),
            false,
        )
        .await
        .expect_err("rlink --update fallback copy must fail on close(2) ENOSPC");
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected ENOSPC, got: {:#}",
            err.source
        );
        assert_eq!(err.summary.hard_links_created, 1, "{:?}", err.summary);
        assert_eq!(
            err.summary.copy_summary.files_copied, 0,
            "{:?}",
            err.summary
        );
        assert_eq!(
            std::fs::metadata(fuse.backing().join("prev/same.txt"))?.ino(),
            std::fs::metadata(fuse.backing().join("next/same.txt"))?.ino()
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_rcmp_log_writer_finish_fails() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let trees = tempfile::tempdir()?;
        let left = trees.path().join("left");
        let right = trees.path().join("right");
        std::fs::create_dir(&left)?;
        std::fs::create_dir(&right)?;
        std::fs::write(left.join("diff.txt"), b"left-version")?;
        std::fs::write(right.join("diff.txt"), b"right-version-longer")?;
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path("cmp.log")
                    .writable_only(),
            )
            .mount()?;
        let log_path = fuse.path().join("cmp.log");
        let log = cmp::LogWriter::new(Some(&log_path), false, common::OutputFormat::Json).await?;
        let summary =
            cmp::cmp(&PROGRESS, &left, &right, &log, &default_cmp_settings(false)).await?;
        assert!(summary.has_differences());
        let err = log
            .finish()
            .await
            .expect_err("LogWriter::finish must fail on close(2) ENOSPC");
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        assert!(
            has_os_error(&err, libc::ENOSPC),
            "expected ENOSPC on log close, got: {err:#}"
        );
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("Failed to close log file"),
            "expected close-specific log diagnostic, got: {rendered}"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_enospc_filegen_fails_and_does_not_count_file() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::ENOSPC)
                    .path_prefix("gen/")
                    .writable_only(),
            )
            .mount()?;
        // filegen expects its root directory to exist before generating files inside it
        std::fs::create_dir(fuse.backing().join("gen"))?;
        let config = filegen::FileGenConfig::new(fuse.path().join("gen"), vec![], 1, 8 * 1024);
        let err = filegen::filegen(&PROGRESS, &config)
            .await
            .expect_err("filegen must fail when close(2) returns ENOSPC");
        fuse.assert_errno_hit("flush", libc::ENOSPC);
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected ENOSPC, got: {:#}",
            err.source
        );
        let rendered = format!("{:#}", err.source);
        assert!(
            rendered.contains("Error closing"),
            "expected close-specific diagnostic, got: {rendered}"
        );
        assert_eq!(err.summary.files_created, 0, "{:?}", err.summary);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn close_edquot_local_and_remote_copy_fails_and_leaves_file_uncounted() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        std::fs::write(src_dir.path().join("quota.bin"), patterned_bytes(16 * 1024))?;
        let fuse_local = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::EDQUOT)
                    .path("dst/quota.bin")
                    .writable_only(),
            )
            .mount()?;
        let err_local = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse_local.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("local close(2) EDQUOT must fail");
        fuse_local.assert_errno_hit("flush", libc::EDQUOT);
        assert!(has_os_error(&err_local.source, libc::EDQUOT));
        assert_eq!(err_local.summary.files_copied, 0);
        let fuse_remote = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("flush", libc::EDQUOT)
                    .path("dst/quota.bin")
                    .writable_only(),
            )
            .mount()?;
        let outcome = run_remote_copy(
            src_dir.path(),
            &fuse_remote.path().join("dst"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let err_remote = outcome
            .result
            .expect_err("remote close(2) EDQUOT must fail");
        fuse_remote.assert_errno_hit("flush", libc::EDQUOT);
        assert_remote_error_contains(&err_remote, &["quota", "Quota", "os error 122"]);
        assert_remote_error_contains(&err_remote, &["failed closing"]);
        assert_eq!(remote_error_summary(&err_remote).files_copied, 0);
        anyhow::Ok(())
    })
}

// ── Group 2: Mid-file read/write faults & short I/O (local and remote) ────────

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn mid_file_write_eio_local_copy_preserves_owner_only_mode_and_continues_siblings()
-> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        write_mode_file(
            &src_dir.path().join("big.bin"),
            &patterned_bytes(192 * 1024),
            0o644,
        )?;
        write_mode_file(&src_dir.path().join("good.txt"), b"ok-after-eio", 0o644)?;
        let fuse = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("write", libc::EIO)
                    .path("dst/big.bin")
                    .min_offset(65536),
            )
            .mount()?;
        let err = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_all(),
            false,
        )
        .await
        .expect_err("mid-file write EIO must fail local copy");
        fuse.assert_errno_hit("write", libc::EIO);
        assert!(
            has_os_error(&err.source, libc::EIO),
            "expected EIO, got: {:#}",
            err.source
        );
        assert_eq!(err.summary.files_copied, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::read(fuse.backing().join("dst/good.txt"))?,
            b"ok-after-eio"
        );
        let partial_meta = std::fs::metadata(fuse.backing().join("dst/big.bin"))?;
        assert!(
            partial_meta.len() > 0 && partial_meta.len() < 192 * 1024,
            "expected partial write before mid-file EIO, got {} bytes",
            partial_meta.len()
        );
        assert_eq!(
            partial_meta.permissions().mode() & 0o777,
            0o600,
            "partial destination file must remain owner-only 0o600 on mid-file write failure"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn mid_file_read_eio_and_estale_local_copy_fails_cleanly() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        for errno in [libc::EIO, libc::ESTALE] {
            let dst_dir = tempfile::tempdir()?;
            let fuse = FaultFuseMount::builder()
                .rule(
                    FaultRule::errno("read", errno)
                        .path("src/bad.bin")
                        .min_offset(65536),
                )
                .mount()?;
            std::fs::create_dir(fuse.backing().join("src"))?;
            write_mode_file(
                &fuse.backing().join("src/bad.bin"),
                &patterned_bytes(192 * 1024),
                0o644,
            )?;
            write_mode_file(&fuse.backing().join("src/good.txt"), b"good-sibling", 0o644)?;
            let err = copy::copy(
                &PROGRESS,
                &fuse.path().join("src"),
                &dst_dir.path().join("dst"),
                &default_copy_settings(),
                &preserve::preserve_all(),
                false,
            )
            .await
            .expect_err("mid-file read fault must fail local copy");
            fuse.assert_errno_hit("read", errno);
            assert!(
                has_os_error(&err.source, errno),
                "expected errno {errno}, got: {:#}",
                err.source
            );
            assert_eq!(err.summary.files_copied, 1, "{:?}", err.summary);
            assert_eq!(
                std::fs::read(dst_dir.path().join("dst/good.txt"))?,
                b"good-sibling"
            );
            let bad_meta = std::fs::metadata(dst_dir.path().join("dst/bad.bin"))?;
            assert_eq!(
                bad_meta.permissions().mode() & 0o777,
                0o600,
                "failed destination file must remain 0o600 after source read fault"
            );
        }
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn short_read_and_short_write_local_copy_transfers_exact_bytes() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let payload = patterned_bytes(192 * 1024 + 137);
        let fuse = FaultFuseMount::builder()
            .rule(FaultRule::short_io("read", 4096).path("src/payload.bin"))
            .rule(FaultRule::short_io("write", 3500).path("dst/payload.bin"))
            .mount()?;
        std::fs::create_dir(fuse.backing().join("src"))?;
        std::fs::write(fuse.backing().join("src/payload.bin"), &payload)?;
        let summary = copy::copy(
            &PROGRESS,
            &fuse.path().join("src"),
            &fuse.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await?;
        fuse.assert_short_io_hit("read");
        fuse.assert_short_io_hit("write");
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.bytes_copied, payload.len() as u64);
        let copied = std::fs::read(fuse.backing().join("dst/payload.bin"))?;
        assert_eq!(copied, payload, "short read/write corrupted copied bytes");
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn mid_file_source_read_eio_remote_copy_fails_without_silent_truncation() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        for fail_early in [false, true] {
            let dst_dir = tempfile::tempdir()?;
            let fuse = FaultFuseMount::builder()
                .rule(
                    FaultRule::errno("read", libc::EIO)
                        .path("src/bad.bin")
                        .min_offset(65536),
                )
                .mount()?;
            std::fs::create_dir(fuse.backing().join("src"))?;
            write_mode_file(
                &fuse.backing().join("src/bad.bin"),
                &patterned_bytes(192 * 1024),
                0o644,
            )?;
            let outcome = run_remote_copy(
                &fuse.path().join("src"),
                &dst_dir.path().join("dst"),
                fail_early,
                false,
                preserve::preserve_all(),
            )
            .await?;
            let err = outcome
                .result
                .expect_err("remote source mid-file read EIO must fail");
            fuse.assert_errno_hit("read", libc::EIO);
            assert_remote_error_contains(&err, EIO_DIAGNOSTICS);
            let summary = remote_error_summary(&err);
            assert_eq!(
                summary.files_copied, 0,
                "truncated bad.bin must not be counted (fail_early={fail_early}): {summary:?}"
            );
            let bad_dst = dst_dir.path().join("dst/bad.bin");
            if bad_dst.exists() {
                let meta = std::fs::metadata(&bad_dst)?;
                assert!(
                    meta.len() < 192 * 1024,
                    "truncated file must not contain full payload"
                );
                assert_eq!(
                    meta.permissions().mode() & 0o777,
                    0o600,
                    "truncated remote destination file must stay 0o600 (fail_early={fail_early})"
                );
            }
        }
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn mid_file_destination_write_enospc_remote_copy_fails_and_preserves_0600() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        for fail_early in [false, true] {
            let src_dir = tempfile::tempdir()?;
            write_mode_file(
                &src_dir.path().join("bad.bin"),
                &patterned_bytes(192 * 1024),
                0o644,
            )?;
            write_mode_file(&src_dir.path().join("good.txt"), b"remote-dst-good", 0o644)?;
            let fuse = FaultFuseMount::builder()
                .rule(
                    FaultRule::errno("write", libc::ENOSPC)
                        .path("dst/bad.bin")
                        .min_offset(65536),
                )
                .mount()?;
            let outcome = run_remote_copy(
                src_dir.path(),
                &fuse.path().join("dst"),
                fail_early,
                false,
                preserve::preserve_all(),
            )
            .await?;
            let err = outcome
                .result
                .expect_err("remote destination mid-file write ENOSPC must fail");
            fuse.assert_errno_hit("write", libc::ENOSPC);
            assert_remote_error_contains(&err, ENOSPC_DIAGNOSTICS);
            let bad_meta = std::fs::metadata(fuse.backing().join("dst/bad.bin"))?;
            assert_eq!(
                bad_meta.permissions().mode() & 0o777,
                0o600,
                "partial remote destination must remain 0o600 (fail_early={fail_early})"
            );
            if !fail_early {
                assert_eq!(remote_error_summary(&err).files_copied, 1);
                assert_eq!(
                    std::fs::read(fuse.backing().join("dst/good.txt"))?,
                    b"remote-dst-good"
                );
            }
        }
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn short_read_and_short_write_remote_copy_transfers_exact_bytes() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let payload = patterned_bytes(192 * 1024 + 271);
        let fuse = FaultFuseMount::builder()
            .rule(FaultRule::short_io("read", 4096).path("src/payload.bin"))
            .rule(FaultRule::short_io("write", 3500).path("dst/payload.bin"))
            .mount()?;
        std::fs::create_dir(fuse.backing().join("src"))?;
        std::fs::write(fuse.backing().join("src/payload.bin"), &payload)?;
        let outcome = run_remote_copy(
            &fuse.path().join("src"),
            &fuse.path().join("dst"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let summary = outcome
            .result
            .expect("short read/write remote copy must succeed");
        fuse.assert_short_io_hit("read");
        fuse.assert_short_io_hit("write");
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.bytes_copied, payload.len() as u64);
        assert_eq!(
            std::fs::read(fuse.backing().join("dst/payload.bin"))?,
            payload,
            "short read/write corrupted remote copied bytes"
        );
        anyhow::Ok(())
    })
}

// ── Group 3: Directory, metadata, symlink & hardlink faults across all tools ─

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rcp_local_and_remote_readdir_readlink_and_lookup_faults() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        // subcase A: readdir EIO on src/bad_dir (local and remote)
        let fuse_dir = FaultFuseMount::builder()
            .rule(FaultRule::errno("readdir", libc::EIO).path("src/bad_dir"))
            .mount()?;
        std::fs::create_dir_all(fuse_dir.backing().join("src/bad_dir"))?;
        std::fs::write(fuse_dir.backing().join("src/bad_dir/hidden.txt"), b"x")?;
        std::fs::create_dir_all(fuse_dir.backing().join("src/good_dir"))?;
        std::fs::write(fuse_dir.backing().join("src/good_dir/ok.txt"), b"ok")?;
        let local_dst = tempfile::tempdir()?;
        let err = copy::copy(
            &PROGRESS,
            &fuse_dir.path().join("src"),
            &local_dst.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("readdir EIO must fail local copy");
        fuse_dir.assert_errno_hit("readdir", libc::EIO);
        assert!(has_os_error(&err.source, libc::EIO));
        assert_eq!(err.summary.files_copied, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::read(local_dst.path().join("dst/good_dir/ok.txt"))?,
            b"ok"
        );
        let hits_before_remote = fuse_dir.fault_hits().len();
        let remote_dst = tempfile::tempdir()?;
        let outcome = run_remote_copy(
            &fuse_dir.path().join("src"),
            &remote_dst.path().join("dst"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let remote_err = outcome
            .result
            .expect_err("readdir EIO must fail remote copy");
        assert!(
            fuse_dir.fault_hits().len() > hits_before_remote,
            "expected remote readdir fault hit"
        );
        assert_remote_error_contains(&remote_err, EIO_DIAGNOSTICS);
        assert_eq!(remote_error_summary(&remote_err).files_copied, 1);
        assert_eq!(
            std::fs::read(remote_dst.path().join("dst/good_dir/ok.txt"))?,
            b"ok"
        );
        // subcase B: readlink EIO on src/bad_link (local and remote)
        let fuse_sym = FaultFuseMount::builder()
            .rule(FaultRule::errno("readlink", libc::EIO).path("src/bad_link"))
            .mount()?;
        std::fs::create_dir(fuse_sym.backing().join("src"))?;
        symlink("target_name", fuse_sym.backing().join("src/bad_link"))?;
        std::fs::write(fuse_sym.backing().join("src/good.txt"), b"after-link")?;
        let local_dst_sym = tempfile::tempdir()?;
        let err_sym = copy::copy(
            &PROGRESS,
            &fuse_sym.path().join("src"),
            &local_dst_sym.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("readlink EIO must fail local copy");
        fuse_sym.assert_errno_hit("readlink", libc::EIO);
        assert!(has_os_error(&err_sym.source, libc::EIO));
        assert_eq!(err_sym.summary.files_copied, 1);
        let hits_before_remote_sym = fuse_sym.fault_hits().len();
        let remote_dst_sym = tempfile::tempdir()?;
        let outcome_sym = run_remote_copy(
            &fuse_sym.path().join("src"),
            &remote_dst_sym.path().join("dst"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let remote_err_sym = outcome_sym
            .result
            .expect_err("readlink EIO must fail remote copy");
        assert!(
            fuse_sym.fault_hits().len() > hits_before_remote_sym,
            "expected remote readlink fault hit"
        );
        assert_remote_error_contains(&remote_err_sym, EIO_DIAGNOSTICS);
        assert_eq!(remote_error_summary(&remote_err_sym).files_copied, 1);
        // subcase C: lookup ESTALE on src/stale.txt
        let fuse_stale = FaultFuseMount::builder()
            .rule(FaultRule::errno("lookup", libc::ESTALE).path("src/stale.txt"))
            .mount()?;
        std::fs::create_dir(fuse_stale.backing().join("src"))?;
        std::fs::write(fuse_stale.backing().join("src/stale.txt"), b"gone")?;
        std::fs::write(fuse_stale.backing().join("src/good.txt"), b"present")?;
        let local_dst_stale = tempfile::tempdir()?;
        let err_stale = copy::copy(
            &PROGRESS,
            &fuse_stale.path().join("src"),
            &local_dst_stale.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("lookup ESTALE must fail local copy");
        fuse_stale.assert_errno_hit("lookup", libc::ESTALE);
        assert!(has_os_error(&err_stale.source, libc::ESTALE));
        assert_eq!(err_stale.summary.files_copied, 1);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rcp_destination_setattr_mode_and_mkdir_faults() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        // subcase A: setattr(mode) EIO leaves destination file at 0o600
        let src_dir = tempfile::tempdir()?;
        write_mode_file(&src_dir.path().join("secret.bin"), b"data", 0o644)?;
        let fuse_mode = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/secret.bin")
                    .setattr_kind("mode"),
            )
            .mount()?;
        let err_mode = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse_mode.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_all(),
            false,
        )
        .await
        .expect_err("setattr(mode) EIO must fail copy");
        fuse_mode.assert_errno_hit("setattr", libc::EIO);
        assert!(has_os_error(&err_mode.source, libc::EIO));
        assert_eq!(
            std::fs::metadata(fuse_mode.backing().join("dst/secret.bin"))?
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "failed mode widening must leave destination at 0o600"
        );
        // subcase B: mkdir ENOSPC on destination subdirectory
        let src_tree = tempfile::tempdir()?;
        std::fs::create_dir(src_tree.path().join("sub"))?;
        std::fs::write(src_tree.path().join("sub/file.txt"), b"nested")?;
        std::fs::write(src_tree.path().join("top.txt"), b"top")?;
        let fuse_mkdir = FaultFuseMount::builder()
            .rule(FaultRule::errno("mkdir", libc::ENOSPC).path("dst/sub"))
            .mount()?;
        let err_mkdir = copy::copy(
            &PROGRESS,
            src_tree.path(),
            &fuse_mkdir.path().join("dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("mkdir ENOSPC must fail copy");
        fuse_mkdir.assert_errno_hit("mkdir", libc::ENOSPC);
        assert!(has_os_error(&err_mkdir.source, libc::ENOSPC));
        assert_eq!(err_mkdir.summary.files_copied, 1, "{:?}", err_mkdir.summary);
        assert_eq!(
            std::fs::read(fuse_mkdir.backing().join("dst/top.txt"))?,
            b"top"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rrm_unlink_rmdir_and_readdir_faults_honor_fail_early_and_collect_errors() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        // subcase A: unlink EIO in collect-errors mode removes siblings and keeps stuck file
        let fuse_unlink = FaultFuseMount::builder()
            .rule(FaultRule::errno("unlink", libc::EIO).path("target/stuck.txt"))
            .mount()?;
        std::fs::create_dir(fuse_unlink.backing().join("target"))?;
        std::fs::write(fuse_unlink.backing().join("target/a.txt"), b"a")?;
        std::fs::write(fuse_unlink.backing().join("target/stuck.txt"), b"stuck")?;
        std::fs::write(fuse_unlink.backing().join("target/b.txt"), b"b")?;
        let err = rm::rm(
            &PROGRESS,
            &fuse_unlink.path().join("target"),
            &default_rm_settings(false),
        )
        .await
        .expect_err("rrm unlink EIO must fail");
        fuse_unlink.assert_errno_hit("unlink", libc::EIO);
        assert!(has_os_error(&err.source, libc::EIO));
        assert_eq!(err.summary.files_removed, 2, "{:?}", err.summary);
        assert!(!fuse_unlink.backing().join("target/a.txt").exists());
        assert!(!fuse_unlink.backing().join("target/b.txt").exists());
        assert!(fuse_unlink.backing().join("target/stuck.txt").exists());
        // subcase A2: --fail-early on unlink EIO
        let fuse_fe = FaultFuseMount::builder()
            .rule(FaultRule::errno("unlink", libc::EIO).path("target/stuck.txt"))
            .mount()?;
        std::fs::create_dir(fuse_fe.backing().join("target"))?;
        std::fs::write(fuse_fe.backing().join("target/stuck.txt"), b"stuck")?;
        let err_fe = rm::rm(
            &PROGRESS,
            &fuse_fe.path().join("target"),
            &default_rm_settings(true),
        )
        .await
        .expect_err("rrm --fail-early unlink EIO must fail");
        fuse_fe.assert_errno_hit("unlink", libc::EIO);
        assert!(has_os_error(&err_fe.source, libc::EIO));
        // subcase B: rmdir EIO on empty directory
        let fuse_rmdir = FaultFuseMount::builder()
            .rule(FaultRule::errno("rmdir", libc::EIO).path("empty_dir"))
            .mount()?;
        std::fs::create_dir(fuse_rmdir.backing().join("empty_dir"))?;
        let err_rmdir = rm::rm(
            &PROGRESS,
            &fuse_rmdir.path().join("empty_dir"),
            &default_rm_settings(false),
        )
        .await
        .expect_err("rrm rmdir EIO must fail");
        fuse_rmdir.assert_errno_hit("rmdir", libc::EIO);
        assert!(has_os_error(&err_rmdir.source, libc::EIO));
        assert_eq!(err_rmdir.summary.directories_removed, 0);
        // subcase C: readdir ESTALE
        let fuse_rd = FaultFuseMount::builder()
            .rule(FaultRule::errno("readdir", libc::ESTALE).path("stale_dir"))
            .mount()?;
        std::fs::create_dir(fuse_rd.backing().join("stale_dir"))?;
        std::fs::write(fuse_rd.backing().join("stale_dir/file.txt"), b"x")?;
        let err_rd = rm::rm(
            &PROGRESS,
            &fuse_rd.path().join("stale_dir"),
            &default_rm_settings(false),
        )
        .await
        .expect_err("rrm readdir ESTALE must fail");
        fuse_rd.assert_errno_hit("readdir", libc::ESTALE);
        assert!(has_os_error(&err_rd.source, libc::ESTALE));
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rlink_link_and_overwrite_unlink_faults() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        // subcase A: link EIO on dst/bad.txt while dst/good.txt succeeds
        let fuse_link = FaultFuseMount::builder()
            .rule(FaultRule::errno("link", libc::EIO).path("dst/bad.txt"))
            .mount()?;
        std::fs::create_dir(fuse_link.backing().join("src"))?;
        std::fs::write(fuse_link.backing().join("src/bad.txt"), b"bad")?;
        std::fs::write(fuse_link.backing().join("src/good.txt"), b"good")?;
        let err = link::link(
            &PROGRESS,
            fuse_link.path(),
            &fuse_link.path().join("src"),
            &fuse_link.path().join("dst"),
            &None,
            &default_link_settings(false, false),
            false,
        )
        .await
        .expect_err("rlink link EIO must fail");
        fuse_link.assert_errno_hit("link", libc::EIO);
        assert!(has_os_error(&err.source, libc::EIO));
        assert_eq!(err.summary.hard_links_created, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::metadata(fuse_link.backing().join("src/good.txt"))?.ino(),
            std::fs::metadata(fuse_link.backing().join("dst/good.txt"))?.ino()
        );
        // subcase B: unlink EIO during rlink --overwrite preserves existing destination
        let fuse_ow = FaultFuseMount::builder()
            .rule(FaultRule::errno("unlink", libc::EIO).path("dst/existing.txt"))
            .mount()?;
        std::fs::create_dir(fuse_ow.backing().join("src"))?;
        std::fs::create_dir(fuse_ow.backing().join("dst"))?;
        std::fs::write(
            fuse_ow.backing().join("src/existing.txt"),
            b"new-content-longer",
        )?;
        std::fs::write(fuse_ow.backing().join("dst/existing.txt"), b"old")?;
        let err_ow = link::link(
            &PROGRESS,
            fuse_ow.path(),
            &fuse_ow.path().join("src"),
            &fuse_ow.path().join("dst"),
            &None,
            &default_link_settings(true, true),
            false,
        )
        .await
        .expect_err("rlink --overwrite unlink EIO must fail");
        fuse_ow.assert_errno_hit("unlink", libc::EIO);
        assert!(has_os_error(&err_ow.source, libc::EIO));
        assert_eq!(
            std::fs::read(fuse_ow.backing().join("dst/existing.txt"))?,
            b"old"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rcmp_readdir_and_lookup_faults_never_report_false_match() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let log = cmp::LogWriter::silent().await?;
        // subcase A: readdir EIO on identical directory trees
        let fuse_rd = FaultFuseMount::builder()
            .rule(FaultRule::errno("readdir", libc::EIO).path("left/sub"))
            .mount()?;
        let mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        for side in ["left", "right"] {
            std::fs::create_dir_all(fuse_rd.backing().join(side).join("sub"))?;
            let f = fuse_rd.backing().join(side).join("sub/file.txt");
            std::fs::write(&f, b"same")?;
            filetime::set_file_mtime(&f, mtime)?;
            filetime::set_file_mtime(fuse_rd.backing().join(side).join("sub"), mtime)?;
            filetime::set_file_mtime(fuse_rd.backing().join(side), mtime)?;
        }
        let err_rd = match cmp::cmp(
            &PROGRESS,
            &fuse_rd.path().join("left"),
            &fuse_rd.path().join("right"),
            &log,
            &default_cmp_settings(false),
        )
        .await
        {
            Ok(summary) => panic!("rcmp readdir EIO must fail rather than succeed: {summary}"),
            Err(err) => err,
        };
        fuse_rd.assert_errno_hit("readdir", libc::EIO);
        assert!(
            has_os_error(&err_rd, libc::EIO),
            "expected EIO, got: {err_rd:#}"
        );
        // subcase B: lookup ESTALE on a child entry
        let fuse_stale = FaultFuseMount::builder()
            .rule(FaultRule::errno("lookup", libc::ESTALE).path("left/entry.txt"))
            .mount()?;
        for side in ["left", "right"] {
            std::fs::create_dir(fuse_stale.backing().join(side))?;
            let f = fuse_stale.backing().join(side).join("entry.txt");
            std::fs::write(&f, b"same")?;
            filetime::set_file_mtime(&f, mtime)?;
            filetime::set_file_mtime(fuse_stale.backing().join(side), mtime)?;
        }
        let err_stale = match cmp::cmp(
            &PROGRESS,
            &fuse_stale.path().join("left"),
            &fuse_stale.path().join("right"),
            &log,
            &default_cmp_settings(false),
        )
        .await
        {
            Ok(summary) => panic!("rcmp lookup ESTALE must fail rather than succeed: {summary}"),
            Err(err) => err,
        };
        fuse_stale.assert_errno_hit("lookup", libc::ESTALE);
        assert!(
            has_os_error(&err_stale, libc::ESTALE),
            "expected ESTALE, got: {err_stale:#}"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rchm_setattr_mode_and_readdir_faults_honor_fail_early() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        // subcase A: setattr(mode) EIO on tree/bad.txt while tree/good.txt updates
        let fuse_mode = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("tree/bad.txt")
                    .setattr_kind("mode"),
            )
            .mount()?;
        std::fs::create_dir(fuse_mode.backing().join("tree"))?;
        write_mode_file(&fuse_mode.backing().join("tree/bad.txt"), b"bad", 0o600)?;
        write_mode_file(&fuse_mode.backing().join("tree/good.txt"), b"good", 0o600)?;
        let err = chmod::chmod(
            &PROGRESS,
            &fuse_mode.path().join("tree"),
            &file_mode_chmod_settings(0o644, false),
        )
        .await
        .expect_err("rchm setattr(mode) EIO must fail");
        fuse_mode.assert_errno_hit("setattr", libc::EIO);
        assert!(has_os_error(&err.source, libc::EIO));
        assert_eq!(err.summary.files_changed, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::metadata(fuse_mode.backing().join("tree/good.txt"))?
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
        assert_eq!(
            std::fs::metadata(fuse_mode.backing().join("tree/bad.txt"))?
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        // subcase A2: --fail-early
        let fuse_fe = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("tree/bad.txt")
                    .setattr_kind("mode"),
            )
            .mount()?;
        std::fs::create_dir(fuse_fe.backing().join("tree"))?;
        write_mode_file(&fuse_fe.backing().join("tree/bad.txt"), b"bad", 0o600)?;
        let err_fe = chmod::chmod(
            &PROGRESS,
            &fuse_fe.path().join("tree"),
            &file_mode_chmod_settings(0o644, true),
        )
        .await
        .expect_err("rchm --fail-early setattr(mode) EIO must fail");
        fuse_fe.assert_errno_hit("setattr", libc::EIO);
        assert!(has_os_error(&err_fe.source, libc::EIO));
        // subcase B: readdir EIO
        let fuse_rd = FaultFuseMount::builder()
            .rule(FaultRule::errno("readdir", libc::EIO).path("tree/bad_dir"))
            .mount()?;
        std::fs::create_dir_all(fuse_rd.backing().join("tree/bad_dir"))?;
        write_mode_file(&fuse_rd.backing().join("tree/bad_dir/f.txt"), b"x", 0o600)?;
        let err_rd = chmod::chmod(
            &PROGRESS,
            &fuse_rd.path().join("tree"),
            &file_mode_chmod_settings(0o644, false),
        )
        .await
        .expect_err("rchm readdir EIO must fail");
        fuse_rd.assert_errno_hit("readdir", libc::EIO);
        assert!(has_os_error(&err_rd.source, libc::EIO));
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn lseek_seek_data_eio_local_copy_propagates_error_instead_of_masking() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt as _;
    build_runtime()?.block_on(async {
        let dst_dir = tempfile::tempdir()?;
        let fuse = FaultFuseMount::builder()
            .rule(FaultRule::errno("lseek", libc::EIO).path("src/sparse.bin"))
            .mount()?;
        std::fs::create_dir(fuse.backing().join("src"))?;
        // sparse file >= 128 KiB so --sparse=auto enters SEEK_DATA probing locally
        let sparse_path = fuse.backing().join("src/sparse.bin");
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&sparse_path)?;
            file.set_len(8 * 1024 * 1024)?;
            file.write_all_at(b"HEAD", 0)?;
            file.write_all_at(b"TAIL", 4 * 1024 * 1024)?;
            file.sync_all()?;
        }
        std::fs::set_permissions(&sparse_path, std::fs::Permissions::from_mode(0o644))?;
        let mut settings = default_copy_settings();
        // bypass copy_file_range so copy_data exercises the SEEK_DATA probe directly
        settings.reflink = copy_data::ReflinkMode::Never;
        let err = copy::copy(
            &PROGRESS,
            &fuse.path().join("src"),
            &dst_dir.path().join("dst"),
            &settings,
            &preserve::preserve_all(),
            false,
        )
        .await
        .expect_err("genuine EIO from lseek(SEEK_DATA) must propagate instead of falling back");
        fuse.assert_errno_hit("lseek", libc::EIO);
        assert!(
            has_os_error(&err.source, libc::EIO),
            "expected EIO from SEEK_DATA, got: {:#}",
            err.source
        );
        assert_eq!(err.summary.files_copied, 0);
        assert_eq!(
            std::fs::metadata(dst_dir.path().join("dst/sparse.bin"))?
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn preserve_acl_xattr_eio_fails_closed_and_keeps_dst_0600() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let mut preserve_acl = preserve::preserve_all();
        preserve_acl.file.acl = true;
        // subcase A: source listxattr EIO fails closed on local and remote copy without creating dst
        // (read_acls_fd probes flistxattr first before issuing fgetxattr)
        let fuse_src = FaultFuseMount::builder()
            .rule(FaultRule::errno("listxattr", libc::EIO).path("src/file.bin"))
            .mount()?;
        std::fs::create_dir(fuse_src.backing().join("src"))?;
        write_mode_file(&fuse_src.backing().join("src/file.bin"), b"acl-data", 0o644)?;
        let local_dst = tempfile::tempdir()?;
        let err_local = copy::copy(
            &PROGRESS,
            &fuse_src.path().join("src"),
            &local_dst.path().join("dst"),
            &default_copy_settings(),
            &preserve_acl,
            false,
        )
        .await
        .expect_err("source listxattr EIO under --preserve=acl must fail closed");
        fuse_src.assert_errno_hit("listxattr", libc::EIO);
        assert!(has_os_error(&err_local.source, libc::EIO));
        assert!(!local_dst.path().join("dst/file.bin").exists());
        let hits_before_remote = fuse_src.fault_hits().len();
        let remote_dst = tempfile::tempdir()?;
        let outcome = run_remote_copy(
            &fuse_src.path().join("src"),
            &remote_dst.path().join("dst"),
            false,
            false,
            preserve_acl,
        )
        .await?;
        let err_remote = outcome
            .result
            .expect_err("remote source listxattr EIO under --preserve=acl must fail closed");
        assert!(
            fuse_src.fault_hits().len() > hits_before_remote,
            "expected remote listxattr fault hit"
        );
        assert_remote_error_contains(&err_remote, EIO_DIAGNOSTICS);
        assert!(!remote_dst.path().join("dst/file.bin").exists());
        // subcase B: destination removexattr EIO fails closed BEFORE widening chmod (dst stays 0o600)
        let src_dir = tempfile::tempdir()?;
        write_mode_file(&src_dir.path().join("file.bin"), b"acl-dst-data", 0o644)?;
        let fuse_dst = FaultFuseMount::builder()
            .rule(FaultRule::errno("removexattr", libc::EIO).path("dst/file.bin"))
            .mount()?;
        let err_dst = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse_dst.path().join("dst"),
            &default_copy_settings(),
            &preserve_acl,
            false,
        )
        .await
        .expect_err("destination removexattr EIO under --preserve=acl must fail closed");
        fuse_dst.assert_errno_hit("removexattr", libc::EIO);
        assert!(has_os_error(&err_dst.source, libc::EIO));
        assert_eq!(err_dst.summary.files_copied, 0);
        assert_eq!(
            std::fs::metadata(fuse_dst.backing().join("dst/file.bin"))?
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "destination file must stay 0o600 when clearing inherited ACL fails"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn rcp_delete_unlink_eio_fails_and_deletes_other_stale_entries() -> anyhow::Result<()> {
    build_runtime()?.block_on(async {
        let src_dir = tempfile::tempdir()?;
        std::fs::write(src_dir.path().join("keep.txt"), b"keep")?;
        let fuse = FaultFuseMount::builder()
            .rule(FaultRule::errno("unlink", libc::EIO).path("dst/stuck_extra.txt"))
            .mount()?;
        std::fs::create_dir(fuse.backing().join("dst"))?;
        std::fs::write(fuse.backing().join("dst/stuck_extra.txt"), b"cannot-delete")?;
        std::fs::write(fuse.backing().join("dst/removable_extra.txt"), b"delete-me")?;
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.delete = Some(common::delete::DeleteSettings {
            delete_excluded: false,
        });
        let err = copy::copy(
            &PROGRESS,
            src_dir.path(),
            &fuse.path().join("dst"),
            &settings,
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("rcp --delete unlink EIO must fail");
        fuse.assert_errno_hit("unlink", libc::EIO);
        assert!(has_os_error(&err.source, libc::EIO));
        assert_eq!(std::fs::read(fuse.backing().join("dst/keep.txt"))?, b"keep");
        assert!(!fuse.backing().join("dst/removable_extra.txt").exists());
        assert!(fuse.backing().join("dst/stuck_extra.txt").exists());
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn remote_sparse_copy_over_fuse_preserves_holes_and_handles_modes() -> anyhow::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    build_runtime()?.block_on(async {
        let logical: u64 = 8 * 1024 * 1024;
        let sparse_limit: u64 = 6 * 1024 * 1024;
        // subcase A: normal FUSE source -> local dst under Auto vs Never
        let fuse_src = FaultFuseMount::builder().mount()?;
        std::fs::create_dir(fuse_src.backing().join("src"))?;
        let sparse_backing = fuse_src.backing().join("src/sparse.bin");
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&sparse_backing)?;
            file.set_len(logical)?;
            file.write_all_at(b"HEAD", 0)?;
            file.write_all_at(b"MIDDLE", 4 * 1024 * 1024)?;
            file.sync_all()?;
        }
        let expected = std::fs::read(&sparse_backing)?;
        let dst_auto_dir = tempfile::tempdir()?;
        let outcome = run_remote_copy_with_options(
            &fuse_src.path().join("src"),
            &dst_auto_dir.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                ..Default::default()
            },
        )
        .await?;
        let summary = outcome.result?;
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.bytes_copied, logical);
        let dst_auto_file = dst_auto_dir.path().join("dst/sparse.bin");
        assert_eq!(std::fs::read(&dst_auto_file)?, expected);
        assert!(
            std::fs::metadata(&dst_auto_file)?.blocks() * 512 < sparse_limit,
            "remote Auto over FUSE must preserve holes"
        );
        let dst_never_dir = tempfile::tempdir()?;
        let outcome_never = run_remote_copy_with_options(
            &fuse_src.path().join("src"),
            &dst_never_dir.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::Never,
                ..Default::default()
            },
        )
        .await?;
        outcome_never.result?;
        let dst_never_file = dst_never_dir.path().join("dst/sparse.bin");
        assert_eq!(std::fs::read(&dst_never_file)?, expected);
        assert_eq!(
            copy_data::probe_initial_sparse_extent(
                &std::fs::File::open(&dst_never_file)?,
                logical
            )?,
            copy_data::InitialSparseProbe::Dense,
            "remote Never over FUSE must write holes densely"
        );
        // subcase B: FUSE --no-seek-data source with dense zeros -> Auto falls back to Raw,
        // Always still punches holes via zero-block scanning
        let fuse_no_seek = FaultFuseMount::builder().no_seek_data(true).mount()?;
        std::fs::create_dir(fuse_no_seek.backing().join("src"))?;
        let mut dense_zeros = vec![0u8; logical as usize];
        dense_zeros[..8].copy_from_slice(b"NOSEEKHD");
        dense_zeros[4 * 1024 * 1024..4 * 1024 * 1024 + 8].copy_from_slice(b"NOSEEKMD");
        {
            let mut file = std::fs::File::create(fuse_no_seek.backing().join("src/zeros.bin"))?;
            file.write_all(&dense_zeros)?;
            file.sync_all()?;
        }
        let dst_noseek_auto = tempfile::tempdir()?;
        run_remote_copy_with_options(
            &fuse_no_seek.path().join("src"),
            &dst_noseek_auto.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                ..Default::default()
            },
        )
        .await?
        .result?;
        assert_eq!(
            std::fs::read(dst_noseek_auto.path().join("dst/zeros.bin"))?,
            dense_zeros
        );
        let dst_noseek_always = tempfile::tempdir()?;
        run_remote_copy_with_options(
            &fuse_no_seek.path().join("src"),
            &dst_noseek_always.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::Always(copy_data::SparseZeroBlockSize::default()),
                ..Default::default()
            },
        )
        .await?
        .result?;
        let dst_always_file = dst_noseek_always.path().join("dst/zeros.bin");
        assert_eq!(std::fs::read(&dst_always_file)?, dense_zeros);
        assert!(
            std::fs::metadata(&dst_always_file)?.blocks() * 512 < sparse_limit,
            "remote Always on --no-seek-data FUSE must punch holes from zero blocks"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn remote_sparse_lseek_eio_skips_failed_file_and_copies_sibling() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt as _;
    build_runtime()?.block_on(async {
        let logical: u64 = 8 * 1024 * 1024;
        let sparse_limit: u64 = 6 * 1024 * 1024;
        let fuse_src = FaultFuseMount::builder()
            .rule(FaultRule::errno("lseek", libc::EIO).path("src/bad_sparse.bin"))
            .mount()?;
        std::fs::create_dir(fuse_src.backing().join("src"))?;
        for name in ["bad_sparse.bin", "good_sparse.bin"] {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(fuse_src.backing().join("src").join(name))?;
            file.set_len(logical)?;
            file.write_all_at(b"DATA", 0)?;
            file.write_all_at(b"END!", 4 * 1024 * 1024)?;
            file.sync_all()?;
        }
        let expected_good = std::fs::read(fuse_src.backing().join("src/good_sparse.bin"))?;
        let dst_dir = tempfile::tempdir()?;
        let outcome = run_remote_copy_with_options(
            &fuse_src.path().join("src"),
            &dst_dir.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                max_connections: 1,
                ..Default::default()
            },
        )
        .await?;
        let err = outcome
            .result
            .expect_err("lseek EIO on sparse source must fail the copy");
        fuse_src.assert_errno_hit("lseek", libc::EIO);
        assert_remote_error_contains(&err, EIO_DIAGNOSTICS);
        // pre-header probe failure sends FileSkipped, so bad_sparse.bin was never created
        assert!(!dst_dir.path().join("dst/bad_sparse.bin").exists());
        // sibling sparse file still succeeded cleanly over the same single pooled connection
        let good_dst = dst_dir.path().join("dst/good_sparse.bin");
        assert_eq!(std::fs::read(&good_dst)?, expected_good);
        assert!(std::fs::metadata(&good_dst)?.blocks() * 512 < sparse_limit);
        // root sparse file pre-header lseek EIO is fatal without creating destination
        let root_dst_dir = tempfile::tempdir()?;
        let root_outcome = run_remote_copy_with_options(
            &fuse_src.path().join("src/bad_sparse.bin"),
            &root_dst_dir.path().join("bad_root.bin"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                max_connections: 1,
                ..Default::default()
            },
        )
        .await?;
        let root_err = root_outcome
            .result
            .expect_err("root sparse file lseek EIO must fail fatally");
        assert_remote_error_contains(&root_err, EIO_DIAGNOSTICS);
        assert!(!root_dst_dir.path().join("bad_root.bin").exists());
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn remote_sparse_short_io_and_post_terminator_ftruncate_eio() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt as _;
    build_runtime()?.block_on(async {
        let logical: u64 = 8 * 1024 * 1024;
        let sparse_limit: u64 = 6 * 1024 * 1024;
        // subcase A: short reads on source + short writes on destination preserve sparse bytes and holes
        let fuse_src = FaultFuseMount::builder()
            .rule(FaultRule::short_io("read", 2500).path("src/short_sparse.bin"))
            .mount()?;
        let fuse_dst = FaultFuseMount::builder()
            .rule(FaultRule::short_io("write", 700).path("dst/short_sparse.bin"))
            .mount()?;
        std::fs::create_dir(fuse_src.backing().join("src"))?;
        let src_file = fuse_src.backing().join("src/short_sparse.bin");
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&src_file)?;
            file.set_len(logical)?;
            file.write_all_at(&vec![0x5Au8; 16 * 1024], 4096)?;
            file.write_all_at(&vec![0xA5u8; 12 * 1024], 4 * 1024 * 1024)?;
            file.sync_all()?;
        }
        let expected = std::fs::read(&src_file)?;
        run_remote_copy_with_options(
            &fuse_src.path().join("src"),
            &fuse_dst.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                ..Default::default()
            },
        )
        .await?
        .result?;
        fuse_src.assert_short_io_hit("read");
        fuse_dst.assert_short_io_hit("write");
        let dst_backing = fuse_dst.backing().join("dst/short_sparse.bin");
        assert_eq!(std::fs::read(&dst_backing)?, expected);
        assert!(std::fs::metadata(&dst_backing)?.blocks() * 512 < sparse_limit);
        // subcase B: post-terminator ftruncate EIO on an all-hole file is DataConsumed, so
        // the single pooled connection continues cleanly and copies the sibling sparse file
        let src_dir = tempfile::tempdir()?;
        let bad_hole = src_dir.path().join("a_bad_trunc.bin");
        std::fs::File::create(&bad_hole)?.set_len(logical)?;
        std::fs::set_permissions(&bad_hole, std::fs::Permissions::from_mode(0o644))?;
        let good_sibling = src_dir.path().join("b_good_sibling.bin");
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&good_sibling)?;
            file.set_len(logical)?;
            file.write_all_at(b"SIBLING-DATA", 4 * 1024 * 1024)?;
            file.sync_all()?;
        }
        std::fs::set_permissions(&good_sibling, std::fs::Permissions::from_mode(0o644))?;
        let expected_sibling = std::fs::read(&good_sibling)?;
        let fuse_trunc = FaultFuseMount::builder()
            .rule(
                FaultRule::errno("setattr", libc::EIO)
                    .path("dst/a_bad_trunc.bin")
                    .setattr_kind("size"),
            )
            .mount()?;
        let outcome = run_remote_copy_with_options(
            src_dir.path(),
            &fuse_trunc.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::default(),
                preserve: preserve::preserve_all(),
                max_connections: 1,
                ..Default::default()
            },
        )
        .await?;
        let err = outcome
            .result
            .expect_err("destination ftruncate EIO must fail the copy");
        fuse_trunc.assert_errno_hit("setattr", libc::EIO);
        assert_remote_error_contains(&err, EIO_DIAGNOSTICS);
        // failed file stays un-widened at 0o600 and uncounted
        assert_eq!(
            std::fs::metadata(fuse_trunc.backing().join("dst/a_bad_trunc.bin"))?
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "file failing post-terminator ftruncate must stay 0o600"
        );
        let summary = remote_error_summary(&err);
        assert_eq!(summary.files_copied, 1);
        assert_eq!(summary.bytes_copied, logical);
        let dst_sibling = fuse_trunc.backing().join("dst/b_good_sibling.bin");
        assert_eq!(std::fs::read(&dst_sibling)?, expected_sibling);
        assert!(std::fs::metadata(&dst_sibling)?.blocks() * 512 < sparse_limit);
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn compressed_blocks_auto_min_size_and_dense_fallback_local_and_remote() -> anyhow::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    build_runtime()?.block_on(async {
        let small_len: u64 = 64 * 1024;
        let large_len: u64 = 512 * 1024;
        let sparse_len: u64 = 8 * 1024 * 1024;
        let sparse_limit: u64 = 6 * 1024 * 1024;
        let small_bytes = patterned_bytes(small_len as usize);
        let large_bytes = patterned_bytes(large_len as usize);
        let setup_tree = |backing: &Path| -> anyhow::Result<Vec<u8>> {
            let src_dir = backing.join("src");
            std::fs::create_dir(&src_dir)?;
            for (name, bytes) in [
                ("small_compressed.bin", &small_bytes),
                ("large_compressed.bin", &large_bytes),
            ] {
                let mut f = std::fs::File::create(src_dir.join(name))?;
                f.write_all(bytes)?;
                f.sync_all()?;
            }
            let sparse_path = src_dir.join("sparse.bin");
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&sparse_path)?;
            file.set_len(sparse_len)?;
            file.write_all_at(b"HEAD", 0)?;
            file.write_all_at(b"TAIL", 4 * 1024 * 1024)?;
            file.sync_all()?;
            Ok(std::fs::read(&sparse_path)?)
        };
        // 1. default --sparse=auto (128 KiB): on a filesystem reporting compressed st_blocks
        // (< size / 512, like ZFS), small_compressed.bin (< 128 KiB) must incur ZERO SEEK_DATA/
        // SEEK_HOLE calls, large_compressed.bin (>= 128 KiB) probes and falls back cleanly to
        // Dense/Raw, and sparse.bin preserves holes — verified for both local userspace and remote.
        for is_remote in [false, true] {
            let fuse = FaultFuseMount::builder()
                .compressed_blocks(true)
                .rule(FaultRule::observe("lseek"))
                .mount()?;
            let sparse_expected = setup_tree(fuse.backing())?;
            // confirm the mounted FUSE reports compressed st_blocks < size for both dense files
            for (name, len) in [
                ("small_compressed.bin", small_len),
                ("large_compressed.bin", large_len),
            ] {
                let blocks = std::fs::metadata(fuse.path().join("src").join(name))?.blocks();
                assert!(
                    blocks * 512 < len,
                    "expected compressed st_blocks on {name}: {} >= {len}",
                    blocks * 512
                );
            }
            let dst_dir = tempfile::tempdir()?;
            let dst_root = dst_dir.path().join("dst");
            if is_remote {
                run_remote_copy_with_options(
                    &fuse.path().join("src"),
                    &dst_root,
                    RemoteCopyOptions {
                        sparse: copy_data::SparsePolicy::default(),
                        ..Default::default()
                    },
                )
                .await?
                .result?;
            } else {
                let mut settings = default_copy_settings();
                settings.reflink = copy_data::ReflinkMode::Never;
                settings.sparse = copy_data::SparsePolicy::default();
                copy::copy(
                    &PROGRESS,
                    &fuse.path().join("src"),
                    &dst_root,
                    &settings,
                    &preserve::preserve_none(),
                    false,
                )
                .await?;
            }
            fuse.assert_not_observed("lseek", "src/small_compressed.bin");
            fuse.assert_observed("lseek", "src/large_compressed.bin");
            fuse.assert_observed("lseek", "src/sparse.bin");
            assert_eq!(
                std::fs::read(dst_root.join("small_compressed.bin"))?,
                small_bytes
            );
            assert_eq!(
                std::fs::read(dst_root.join("large_compressed.bin"))?,
                large_bytes
            );
            assert_eq!(
                copy_data::probe_initial_sparse_extent(
                    &std::fs::File::open(dst_root.join("large_compressed.bin"))?,
                    large_len
                )?,
                copy_data::InitialSparseProbe::Dense
            );
            assert_eq!(std::fs::read(dst_root.join("sparse.bin"))?, sparse_expected);
            assert!(std::fs::metadata(dst_root.join("sparse.bin"))?.blocks() * 512 < sparse_limit);
            assert!(matches!(
                copy_data::probe_initial_sparse_extent(
                    &std::fs::File::open(dst_root.join("sparse.bin"))?,
                    sparse_len
                )?,
                copy_data::InitialSparseProbe::Sparse(_)
            ));
        }
        // 2. --sparse=auto with --sparse-min-size=0 DOES probe small_compressed.bin and still
        // falls back cleanly to Dense/Raw, while --sparse=never issues ZERO lseek calls at all.
        let fuse_zero = FaultFuseMount::builder()
            .compressed_blocks(true)
            .rule(FaultRule::observe("lseek"))
            .mount()?;
        let _ = setup_tree(fuse_zero.backing())?;
        let dst_zero = tempfile::tempdir()?;
        run_remote_copy_with_options(
            &fuse_zero.path().join("src"),
            &dst_zero.path().join("dst"),
            RemoteCopyOptions {
                sparse: copy_data::SparsePolicy::Auto(copy_data::SparseMinSize::new(0)),
                ..Default::default()
            },
        )
        .await?
        .result?;
        fuse_zero.assert_observed("lseek", "src/small_compressed.bin");
        assert_eq!(
            std::fs::read(dst_zero.path().join("dst/small_compressed.bin"))?,
            small_bytes
        );
        let fuse_never = FaultFuseMount::builder()
            .compressed_blocks(true)
            .rule(FaultRule::observe("lseek"))
            .mount()?;
        let _ = setup_tree(fuse_never.backing())?;
        let dst_never = tempfile::tempdir()?;
        let mut never_settings = default_copy_settings();
        never_settings.reflink = copy_data::ReflinkMode::Never;
        never_settings.sparse = copy_data::SparsePolicy::Never;
        copy::copy(
            &PROGRESS,
            &fuse_never.path().join("src"),
            &dst_never.path().join("dst"),
            &never_settings,
            &preserve::preserve_none(),
            false,
        )
        .await?;
        for name in [
            "src/small_compressed.bin",
            "src/large_compressed.bin",
            "src/sparse.bin",
        ] {
            fuse_never.assert_not_observed("lseek", name);
        }
        anyhow::Ok(())
    })
}
