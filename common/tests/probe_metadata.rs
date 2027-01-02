//! Integration test verifying that the per-syscall metadata probes wired into
//! `common::rm`, `common::copy`, and `common::link` actually emit samples
//! when a `SampleSink` is installed.
//!
//! Lives in its own test binary so the process-wide `SampleSink` global is
//! isolated from every other test in the `common` crate.

use common::{chmod, copy, link, preserve, progress, rm};
use congestion::testing::CollectingSink;
use std::os::unix::fs::PermissionsExt;

static PROGRESS: std::sync::LazyLock<progress::Progress> =
    std::sync::LazyLock::new(progress::Progress::new);

// serializes access to the process-wide SampleSink so these tests can't
// race when run under cargo test (which uses threads rather than processes).
static SINK_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn make_tempdir(label: &str) -> std::path::PathBuf {
    let mut idx = 0;
    loop {
        let candidate = std::env::temp_dir().join(format!("rcp_probe_{label}_{idx}"));
        match tokio::fs::create_dir(&candidate).await {
            Ok(()) => return candidate,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => idx += 1,
            Err(err) => panic!("create tempdir: {err:#}"),
        }
    }
}

/// Builds a tree with exactly 5 non-root entries: {a/, b/, a/1.txt, a/2.txt, b/3.txt}.
async fn make_small_tree(root: &std::path::Path) -> std::io::Result<()> {
    tokio::fs::create_dir_all(root.join("a")).await?;
    tokio::fs::create_dir_all(root.join("b")).await?;
    tokio::fs::write(root.join("a").join("1.txt"), b"1").await?;
    tokio::fs::write(root.join("a").join("2.txt"), b"2").await?;
    tokio::fs::write(root.join("b").join("3.txt"), b"3").await?;
    Ok(())
}

fn install_sink() -> std::sync::Arc<CollectingSink> {
    let sink = std::sync::Arc::new(CollectingSink::new());
    congestion::install_sample_sink(sink.clone());
    sink
}

/// Spend the process-global source-root ACL probe before any counting starts.
///
/// The probe (`safedir::warn_if_root_acl_unpreserved_at`) fires at most once per PROCESS and costs
/// 2 source-side metadata ops. Under a runner that puts several tests in ONE process — plain
/// `cargo test`, which is what `nix build`'s `checkPhase` runs — whichever `copy`/`link` test
/// happens to go first pays those 2 and the rest do not, so any per-entry accounting here is
/// otherwise order-dependent and fails nondeterministically. (Under nextest every test gets its own
/// process and they all pay, which is why `just ci` stayed green while `nix build .#rcp-all` did
/// not.) Spending it up front, in every process, makes these counts describe the WALK alone.
///
/// The probe's own cost is owned by `root_acl_probe_cost.rs`, which needs a process where it has
/// not yet been spent — hence a separate integration binary rather than a test in here.
async fn spend_root_acl_probe() {
    let tmp = make_tempdir("spend_acl_probe").await;
    let src = tmp.join("src");
    tokio::fs::create_dir_all(&src).await.expect("create src");
    tokio::fs::write(src.join("f.txt"), b"x")
        .await
        .expect("write file");
    copy::copy(
        &PROGRESS,
        &src,
        &tmp.join("dst"),
        &default_copy_settings(),
        &preserve::preserve_all(),
        true,
    )
    .await
    .expect("warm-up copy succeeds");
}

fn default_copy_settings() -> copy::Settings {
    copy::Settings {
        reflink: common::copy_data::ReflinkMode::default(),
        sparse: common::copy_data::SparsePolicy::default(),
        local_copy_handoff: copy::LocalCopyHandoff::default(),
        cache_hints: common::copy_data::CacheHints::default(),
        local_copy_buffer_retention_limit: common::copy_data::BufferRetentionLimit::default(),
        dereference: false,
        fail_early: false,
        overwrite: false,
        overwrite_compare: common::filecmp::MetadataCmpSettings::default(),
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

async fn empty_directory_destination_samples(parent: &std::path::Path) -> usize {
    // measure root setup under this same parent instead of deriving ancestry from its pathname.
    // mount boundaries and namespace layout change the setup cost, but not per-entry probing
    let src = parent.join("empty-source");
    tokio::fs::create_dir(&src)
        .await
        .expect("create empty source");
    let sink = install_sink();
    copy::copy(
        &PROGRESS,
        &src,
        &parent.join("empty-destination"),
        &default_copy_settings(),
        &preserve::preserve_all(),
        true,
    )
    .await
    .expect("empty baseline copy succeeds");
    congestion::clear_sample_sink();
    sink.metadata_count_for(congestion::Side::Destination)
}

#[tokio::test]
async fn rm_emits_one_metadata_sample_per_tree_entry() {
    let _guard = SINK_GUARD.lock().await;
    let sink = install_sink();
    let tmp = make_tempdir("rm_samples").await;
    let root = tmp.join("tree");
    make_small_tree(&root).await.expect("create tree");
    let result = rm::rm(
        &PROGRESS,
        &root,
        &rm::Settings {
            fail_early: false,
            filter: None,
            dry_run: None,
            time_filter: None,
        },
    )
    .await
    .expect("rm succeeds");
    congestion::clear_sample_sink();
    assert_eq!(result.directories_removed, 3);
    assert_eq!(result.files_removed, 3);
    // Source-side metadata: 1 stat for the top-level path before walking.
    assert!(sink.metadata_count_for(congestion::Side::Source) >= 1);
    // Destination-side metadata: one probe per mutation — 3 remove_file
    // calls (the .txt files) + 3 remove_dir calls (a, b, root tree).
    assert_eq!(sink.metadata_count_for(congestion::Side::Destination), 6);
    // every sample should have a non-zero latency; an all-zero result would
    // mean the probe is bracketing something that isn't a syscall.
    for s in &sink.metadata_samples() {
        assert!(
            s.latency() > std::time::Duration::ZERO,
            "sample latency must be non-zero: {s:?}",
        );
    }
}

#[tokio::test]
async fn rm_modified_before_reuses_classification_metadata() -> anyhow::Result<()> {
    let _guard = SINK_GUARD.lock().await;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("tree");
    make_small_tree(&root).await?;
    std::os::unix::fs::symlink("missing", root.join("link"))?;
    let old = filetime::FileTime::from_unix_time(1, 0);
    for name in ["a/1.txt", "a/2.txt", "b/3.txt", "link", "a", "b", ""] {
        filetime::set_symlink_file_times(root.join(name), old, old)?;
    }
    let preview = async |time_filter| -> anyhow::Result<usize> {
        let sink = install_sink();
        let result = rm::rm(
            &PROGRESS,
            &root,
            &rm::Settings {
                fail_early: true,
                filter: None,
                dry_run: Some(common::config::DryRunMode::Brief),
                time_filter,
            },
        )
        .await;
        congestion::clear_sample_sink();
        let summary = result?;
        assert_eq!(summary.files_removed, 3);
        assert_eq!(summary.directories_removed, 3);
        assert_eq!(summary.symlinks_removed, 1);
        Ok(sink.metadata_count_for(congestion::Side::Source))
    };
    let unfiltered = preview(None).await?;
    let modified = preview(Some(common::filter::TimeFilter {
        modified_before: Some(std::time::Duration::from_hours(1)),
        created_before: None,
    }))
    .await?;
    assert_eq!(
        modified, unfiltered,
        "mtime needs only the classification stat"
    );
    Ok(())
}

#[tokio::test]
async fn chmod_age_filters_probe_only_for_birth_time() -> anyhow::Result<()> {
    let _guard = SINK_GUARD.lock().await;
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("tree");
    make_small_tree(&root).await?;
    std::os::unix::fs::symlink("missing", root.join("link"))?;
    let old = filetime::FileTime::from_unix_time(1, 0);
    for name in ["a/1.txt", "a/2.txt", "link", "a", ""] {
        filetime::set_symlink_file_times(root.join(name), old, old)?;
    }
    let mut includes = common::filter::FilterSettings::new();
    for pattern in ["*.txt", "a/", "link"] {
        includes.add_include(pattern)?;
    }
    let mut settings = chmod::Settings {
        mode: chmod::parse_mode_dsl("f:000 d:000")?,
        owner: chmod::OwnerProgram::default(),
        group: chmod::OwnerProgram::default(),
        no_setid: false,
        fail_early: false,
        defer_dir_changes: false,
        filter: None,
        time_filter: None,
        dry_run: Some(common::config::DryRunMode::Brief),
    };
    let preview = async |settings: &chmod::Settings| -> anyhow::Result<_> {
        let sink = install_sink();
        let result = chmod::chmod(&PROGRESS, &root, settings).await;
        congestion::clear_sample_sink();
        assert_eq!(sink.metadata_count_for(congestion::Side::Source), 0);
        Ok((
            result?,
            sink.metadata_count_for(congestion::Side::Destination),
        ))
    };
    for defer in [false, true] {
        settings.defer_dir_changes = defer;
        for (filter, old_dirs, selected_entries) in [(None, 2, 7), (Some(includes.clone()), 1, 5)] {
            settings.filter = filter;
            settings.time_filter = None;
            let (_, baseline) = preview(&settings).await?;
            settings.time_filter = common::filter::TimeFilter::from_cli_args(Some("1h"), None)?;
            let (summary, probes) = preview(&settings).await?;
            assert_eq!(summary.files_changed, 2);
            assert_eq!(summary.files_skipped, 1);
            assert_eq!(summary.directories_changed, old_dirs);
            assert_eq!(summary.directories_skipped, 3 - old_dirs);
            assert_eq!(summary.symlinks_unchanged, 1);
            assert_eq!(
                probes,
                baseline,
                "mtime-only filtering added metadata probes (defer={defer}, includes={})",
                settings.filter.is_some()
            );
            // a new entry is too young by birth time. keep-going also counts it as skipped
            // when the platform cannot report birth time. each selected inode needs one probe.
            for modified in [None, Some("1h")] {
                settings.time_filter =
                    common::filter::TimeFilter::from_cli_args(modified, Some("1h"))?;
                let (summary, probes) = preview(&settings).await?;
                assert_eq!(summary.files_skipped, 3);
                assert_eq!(summary.directories_skipped, 3);
                assert_eq!(summary.symlinks_skipped, 1);
                assert_eq!(probes, baseline + selected_entries);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn copy_emits_one_metadata_sample_per_tree_entry() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    let tmp = make_tempdir("copy_samples").await;
    let destination_baseline = empty_directory_destination_samples(&tmp).await;
    let sink = install_sink();
    let src = tmp.join("src");
    let dst = tmp.join("dst");
    make_small_tree(&src).await.expect("create src tree");
    copy::copy(
        &PROGRESS,
        &src,
        &dst,
        &default_copy_settings(),
        &preserve::preserve_all(),
        true,
    )
    .await
    .expect("copy succeeds");
    congestion::clear_sample_sink();
    // source-side metadata: one parent open, three directories with classify + open/snapshot,
    // and three files with classify + open/read = 1 + 3 * 2 + 3 * 2 = 13.
    // each snapshot still uses the opened directory fd; fstat shares the open job's probe.
    // listings and data transfers are unprobed. The root ACL probe was spent above
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        13,
        "expected 13 src metadata probes for the fd-based walk",
    );
    // destination-side: 25 payload/metadata jobs plus ancestry. The empty baseline includes
    // root setup and its four jobs, leaving 20 jobs for two subdirs and three files:
    //   - 1 open_root_dir(dst parent)                                          = 1
    //   - 3 dirs:  make_dir + 3 preserve (chown/chmod/utimens)                 = 4 each = 12
    //   - 3 files: create_file + 3 preserve (chown/chmod/utimens)              = 4 each = 12
    //   (make_dir is ONE probed op: its mkdirat + re-open — and, under strict mode, the
    //    inherited-ACL strip — share one blocking closure so no cancellation point can abandon a
    //    created-but-unsanitized directory; the controller sees one slightly longer MkDir sample
    //    instead of a MkDir + a Stat. The overlap identity check shares that creation job too.
    //    copy_file_range is the data path, unprobed)
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        destination_baseline + 20,
        "expected two subdirectories and three copied files beyond root setup",
    );
}

#[tokio::test]
async fn identical_overwrite_plans_without_a_payload_probe() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    let sink = install_sink();
    let tmp = make_tempdir("copy_identical_overwrite_samples").await;
    let src = tmp.join("src");
    let dst = tmp.join("dst");
    tokio::fs::write(&src, b"SRC-NEW").await.expect("write src");
    tokio::fs::write(&dst, b"KEEP-ME").await.expect("write dst");
    tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000))
        .await
        .expect("make src unreadable");
    let result = copy::copy(
        &PROGRESS,
        &src,
        &dst,
        &copy::Settings {
            overwrite: true,
            overwrite_compare: common::filecmp::MetadataCmpSettings {
                size: true,
                ..Default::default()
            },
            ..default_copy_settings()
        },
        &preserve::preserve_none(),
        false,
    )
    .await;
    congestion::clear_sample_sink();
    tokio::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o600))
        .await
        .expect("restore src permissions");
    let summary = result.expect("identical overwrite skips without opening the payload");
    assert_eq!(summary.files_unchanged, 1);
    assert_eq!(summary.files_copied, 0);
    assert_eq!(std::fs::read_to_string(&dst).expect("read dst"), "KEEP-ME");
    // three root-only protection probes (parent open, classification, parent identity), then the
    // ordinary source parent open + classification. The identical skip must not open the payload.
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        5,
        "identical overwrite must not probe the source payload",
    );
    // destination parent open + overwrite-candidate classification; a skip performs no mutation.
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        2,
        "identical overwrite must only preflight the destination",
    );
}

/// End-to-end integration test for the auto-meta-throttle pipeline:
/// `Probe` -> `RoutingSink` -> `ControlUnit<RatioController>` -> `Decision` watch.
///
/// Doesn't drive `throttle::set_max_ops_in_flight` (that's validated in the
/// congestion unit tests). Asserts that the full pipeline flows: running
/// a real rm over a tree results in the controller actually consuming
/// metadata samples (visible via the snapshot's `samples_seen` counter).
#[tokio::test]
async fn auto_meta_pipeline_propagates_probes_to_controller() {
    let _guard = SINK_GUARD.lock().await;
    // Tap the metadata-destination channel: rm's per-file unlinks and
    // dir removals all hit the destination side, so its probes land
    // there. (The pipeline being exercised is the same regardless of
    // which channel we tap; pick the one with the most samples to keep
    // this assertion robust.)
    let mut builder = congestion::RoutingSinkBuilder::new();
    // Per-op routing: rm fires Unlink + RmDir on the destination side.
    // Tap Unlink — the test only asserts samples_seen > 0, which any
    // exercised op kind satisfies; picking one keeps the assertion simple.
    let metadata_rx = builder.metadata_receiver(
        congestion::Side::Destination,
        congestion::MetadataOp::Unlink,
    );
    congestion::install_sample_sink(std::sync::Arc::new(builder.build()));
    let controller = congestion::RatioController::new(congestion::RatioConfig {
        initial_cwnd: 5,
        ..congestion::RatioConfig::default()
    });
    let (unit, mut decision_rx, mut snapshot_rx) = congestion::ControlUnit::new(
        "pipeline-test",
        controller,
        metadata_rx,
        std::time::Duration::from_millis(20),
    );
    let handle = unit.spawn();
    // wait for publication rather than assuming the controller has already been scheduled
    let initial_decision = *tokio::time::timeout(
        std::time::Duration::from_secs(5),
        decision_rx.wait_for(|decision| decision.max_in_flight.is_some()),
    )
    .await
    .expect("controller startup timed out")
    .expect("controller stopped before publishing its initial decision");
    assert_eq!(
        initial_decision.max_in_flight,
        Some(5),
        "ControlUnit must publish the initial cwnd on startup",
    );
    // baseline the snapshot sample count; the assertion below only
    // counts samples observed AFTER this point.
    let samples_before = snapshot_rx.borrow_and_update().samples_seen;
    // walk a tree; probes fire on each metadata syscall and flow through the sink.
    // small_tree under root yields 6 dst probes (3 remove_file + 3 remove_dir).
    let tmp = make_tempdir("pipeline").await;
    let root = tmp.join("tree");
    make_small_tree(&root).await.expect("create tree");
    rm::rm(
        &PROGRESS,
        &root,
        &rm::Settings {
            fail_early: false,
            filter: None,
            dry_run: None,
            time_filter: None,
        },
    )
    .await
    .expect("rm succeeds");
    // the watch retains progress even when publication precedes this wait
    let final_snapshot = *tokio::time::timeout(
        std::time::Duration::from_secs(5),
        snapshot_rx.wait_for(|snapshot| snapshot.samples_seen > samples_before),
    )
    .await
    .expect("controller sample publication timed out")
    .expect("controller stopped before publishing consumed samples");
    let final_decision = *decision_rx.borrow();
    congestion::clear_sample_sink();
    handle.abort();
    // The controller must have ingested the samples that flowed through
    // the routing sink. With the small_tree fixture, rm produces 6 dst
    // probes (3 remove_file + 3 remove_dir); samples_seen is monotonic
    // and any positive delta proves probes -> sink -> control unit ->
    // controller all wired correctly.
    let samples_after = final_snapshot.samples_seen;
    assert!(
        samples_after > samples_before,
        "controller must consume samples — saw {samples_before} before rm and {samples_after} after",
    );
    assert!(
        final_decision.max_in_flight.is_some(),
        "pipeline must keep publishing concrete decisions",
    );
}

#[tokio::test]
async fn filegen_emits_metadata_samples_for_created_dirs_and_files() {
    // filegen creates a tree of dirs + files. Each subdirectory creation
    // (create_dir) and each file open emits one metadata probe. With
    // dirwidth=[2] and numfiles=2, filegen generates files at every
    // level (leaf_files defaults to false, i.e. not leaf-only):
    //   root: 2 files + 2 subdirs created
    //     dir0: 2 files (leaf)
    //     dir1: 2 files (leaf)
    // Totals: 2 create_dir + 6 open = 8 probes.
    let _guard = SINK_GUARD.lock().await;
    let sink = install_sink();
    let tmp = make_tempdir("filegen_samples").await;
    let root = tmp.join("gen");
    tokio::fs::create_dir(&root).await.expect("mkdir root");
    let config = common::filegen::FileGenConfig::new(root, vec![2], 2, 16);
    common::filegen::filegen(&PROGRESS, &config)
        .await
        .expect("filegen succeeds");
    congestion::clear_sample_sink();
    // filegen probes only the destination-side mutations (mkdir + open)
    // — there's no source tree. At least 8: 2 create_dir + 6 file opens.
    assert!(
        sink.metadata_count_for(congestion::Side::Destination) >= 8,
        "expected at least 8 dst metadata probes, got {}",
        sink.metadata_count_for(congestion::Side::Destination)
    );
}

#[tokio::test]
async fn cmp_emits_metadata_samples_per_tree_entry() {
    // cmp walks src and dst in parallel and stats every entry on each
    // side. With identical small_tree fixtures (5 non-root entries)
    // and the root included, cmp_internal recurses 6 times — each
    // recursion does one src and one dst symlink_metadata. The walks
    // themselves are unprobed (Resource::Walk was removed), so the
    // signal comes purely from those symlink_metadata calls.
    let _guard = SINK_GUARD.lock().await;
    let sink = install_sink();
    let tmp = make_tempdir("cmp_samples").await;
    let src = tmp.join("src");
    let dst = tmp.join("dst");
    make_small_tree(&src).await.expect("create src tree");
    make_small_tree(&dst).await.expect("create dst tree");
    let log = common::cmp::LogWriter::silent().await.expect("silent log");
    common::cmp::cmp(
        &PROGRESS,
        &src,
        &dst,
        &log,
        &common::cmp::Settings {
            fail_early: false,
            exit_early: false,
            expand_missing: false,
            is_subset: false,
            compare: enum_map::EnumMap::default(),
            filter: None,
            chunk_size: 0,
        },
    )
    .await
    .expect("cmp succeeds");
    congestion::clear_sample_sink();
    // 6 entries × 1 src symlink_metadata each = 6 src probes.
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        6,
        "expected 6 src metadata probes (one symlink_metadata per entry)",
    );
    // 6 entries × 1 dst symlink_metadata each = 6 dst probes.
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        6,
        "expected 6 dst metadata probes (one symlink_metadata per entry)",
    );
}

#[tokio::test]
async fn cmp_is_subset_does_not_probe_destination_only_entries() {
    // pins that is_subset skips destination enumeration and never probes destination-only entries
    let _guard = SINK_GUARD.lock().await;
    let sink = install_sink();
    let tmp = tempfile::tempdir().expect("create tempdir");
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    make_small_tree(&src).await.expect("create src tree");
    make_small_tree(&dst).await.expect("create dst tree");
    // add extra files and a nested directory in dst that do not exist in src
    let extra_dir = dst.join("extra_only");
    tokio::fs::create_dir(&extra_dir)
        .await
        .expect("create extra_only dir");
    for idx in 0..10 {
        tokio::fs::write(dst.join(format!("extra_{idx}.txt")), "extra")
            .await
            .expect("write extra root file");
        tokio::fs::write(extra_dir.join(format!("nested_{idx}.txt")), "nested")
            .await
            .expect("write extra nested file");
    }
    let log = common::cmp::LogWriter::silent().await.expect("silent log");
    let summary = common::cmp::cmp(
        &PROGRESS,
        &src,
        &dst,
        &log,
        &common::cmp::Settings {
            is_subset: true,
            ..Default::default()
        },
    )
    .await
    .expect("subset cmp succeeds");
    congestion::clear_sample_sink();
    assert!(!summary.has_differences(), "expected no subset differences");
    // 6 entries × 1 src symlink_metadata each = 6 src probes
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        6,
        "expected 6 src metadata probes (one symlink_metadata per src entry)",
    );
    // 6 entries × 1 dst symlink_metadata each = 6 dst probes (none for extra dst entries)
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        6,
        "expected 6 dst metadata probes (extra dst entries must not be probed)",
    );
}

#[tokio::test]
async fn link_update_path_emits_probes_for_update_tree() {
    // Pins the per-file metadata probes that fire when `link` processes
    // entries present in `update/` but not in `src/`. These end up on
    // the spawned `copy::copy` calls inside the update-walk segment of
    // `link_internal`; if that segment regressed and stopped invoking
    // copy (or invoked it without probes), the dst count would drop by
    // the 4 preserve probes per update file (× 3 = 12) and the src
    // count would drop by the per-file `symlink_metadata` (× 3 = 3).
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    let tmp = make_tempdir("link_update_samples").await;
    let destination_baseline = empty_directory_destination_samples(&tmp).await;
    let sink = install_sink();
    let src = tmp.join("src");
    let update = tmp.join("update");
    let dst = tmp.join("dst");
    make_small_tree(&src).await.expect("create src tree");
    tokio::fs::create_dir(&update).await.expect("create update");
    tokio::fs::write(update.join("u1.txt"), b"u1")
        .await
        .expect("u1");
    tokio::fs::write(update.join("u2.txt"), b"u2")
        .await
        .expect("u2");
    tokio::fs::write(update.join("u3.txt"), b"u3")
        .await
        .expect("u3");
    link::link(
        &PROGRESS,
        tmp.as_path(),
        &src,
        &dst,
        &Some(update),
        &link::Settings {
            copy_settings: default_copy_settings(),
            update_compare: common::filecmp::MetadataCmpSettings::default(),
            update_exclusive: false,
            filter: None,
            dry_run: None,
            preserve: preserve::preserve_all(),
        },
        true,
    )
    .await
    .expect("link succeeds");
    congestion::clear_sample_sink();
    // source-side metadata: two parent opens; source/update roots and two source subdirectories
    // each classify + open/snapshot; three source files classify for linking; three update-only
    // files classify + open/read = 2 + 4 * 2 + 3 + 3 * 2 = 19.
    // directory finalization reuses its held directory's entry snapshot
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        19,
        "expected 19 src metadata probes — drops if the update-walk path stops spawning copies \
         for u*.txt",
    );
    // destination-side: 28 payload/metadata jobs plus ancestry; 23 beyond the empty baseline:
    //   - open_root_dir(dst parent)                                              = 1
    //   - 3 dirs (root + a + b): make_dir (one probed op, see the copy test)
    //     + 3 preserve                                                           = 4 each = 12
    //   - 3 src .txt files hard-linked: linkat only (no metadata)                = 1 each = 3
    //   - 3 update-only files via copy_child: create_file + 3 preserve           = 4 each = 12
    //   1 + 12 + 3 + 12 = 28. (Drops if the update-walk path stops spawning copies for u*.txt.)
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        destination_baseline + 23,
        "expected payload and overlap probes — drops if the update-walk path stops spawning copies \
         for u*.txt",
    );
}

#[tokio::test]
async fn link_emits_one_metadata_sample_per_tree_entry() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    let tmp = make_tempdir("link_samples").await;
    let destination_baseline = empty_directory_destination_samples(&tmp).await;
    let sink = install_sink();
    let src = tmp.join("src");
    let dst = tmp.join("dst");
    make_small_tree(&src).await.expect("create src tree");
    link::link(
        &PROGRESS,
        tmp.as_path(),
        &src,
        &dst,
        &None,
        &link::Settings {
            copy_settings: default_copy_settings(),
            update_compare: common::filecmp::MetadataCmpSettings::default(),
            update_exclusive: false,
            filter: None,
            dry_run: None,
            preserve: preserve::preserve_all(),
        },
        true,
    )
    .await
    .expect("link succeeds");
    congestion::clear_sample_sink();
    // source-side metadata: one parent open, three directories with classify + open/snapshot,
    // and three files classified for hard linking = 1 + 3 * 2 + 3 = 10.
    // directory finalization reuses the opened directory's snapshot; listings remain unprobed.
    // the source-root ACL probe was spent above
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Source),
        10,
        "expected 10 src metadata probes for the fd-based link walk",
    );
    // destination-side: 16 payload/metadata jobs plus ancestry; 11 beyond the empty baseline:
    //   - 1 open_root_dir(dst parent)                                            = 1
    //   - 3 dirs:  make_dir (one probed op, see the copy test) + 3 preserve
    //     (chown/chmod/utimens)                                                  = 4 each = 12
    //   - 3 files: hard_link_at (linkat) only — a hard link copies no metadata   = 1 each = 3
    assert_eq!(
        sink.metadata_count_for(congestion::Side::Destination),
        destination_baseline + 11,
        "expected two subdirectories and three hard links beyond root setup",
    );
}

#[tokio::test]
async fn repeated_container_setup_has_a_fixed_cost() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    for (preview, existing, expected) in [(false, false, 4), (false, true, 5), (true, true, 3)] {
        let root = tempfile::tempdir().expect("create fixture");
        for name in ["source-a", "source-b"] {
            std::fs::create_dir(root.path().join(name)).expect("create source");
        }
        if existing {
            for name in ["output-a", "output-b"] {
                std::fs::create_dir(root.path().join(name)).expect("create output");
            }
        }
        let mut settings = default_copy_settings();
        settings.dry_run = preview.then_some(common::config::DryRunMode::Brief);
        settings.ignore_existing = existing;
        let session = copy::CopySession::default();
        session
            .copy(
                &PROGRESS,
                &root.path().join("source-a"),
                &root.path().join("output-a"),
                &settings,
                &preserve::preserve_none(),
                false,
            )
            .await
            .expect("first operand");
        let sink = install_sink();
        session
            .copy(
                &PROGRESS,
                &root.path().join("source-b"),
                &root.path().join("output-b"),
                &settings,
                &preserve::preserve_none(),
                false,
            )
            .await
            .expect("second operand");
        congestion::clear_sample_sink();
        // parent open + one held-position sample, then either one preview open, or real
        // mkdir + final chmod. Ignored existing directories classify + open/snapshot after the
        // failed mkdir, and skip final metadata application.
        assert_eq!(
            sink.metadata_count_for(congestion::Side::Destination),
            expected,
            "preview={preview}, existing={existing}: setup must not repeat ancestor or root resolution"
        );
    }
}

#[tokio::test]
async fn ignore_existing_adds_no_probe_for_directory_counterparts() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    for preview in [false, true] {
        let root = tempfile::tempdir().expect("create fixture");
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join("nested/deep")).expect("create source");
        let mut counts = Vec::new();
        for ignore in [false, true] {
            let destination = root.path().join(format!("destination-{ignore}"));
            std::fs::create_dir_all(destination.join("nested/deep")).expect("create destination");
            let mut settings = default_copy_settings();
            settings.ignore_existing = ignore;
            settings.dry_run = preview.then_some(common::config::DryRunMode::Brief);
            let sink = install_sink();
            copy::copy(
                &PROGRESS,
                &source,
                &destination,
                &settings,
                &preserve::preserve_none(),
                false,
            )
            .await
            .expect("directory copy");
            congestion::clear_sample_sink();
            counts.push(sink.metadata_count_for(congestion::Side::Destination));
        }
        assert_eq!(
            counts[0], counts[1],
            "ignore-existing must reuse directory resolution, preview={preview}"
        );
    }
}

#[tokio::test]
async fn overwrite_protection_adds_only_constant_root_probes() {
    let _guard = SINK_GUARD.lock().await;
    spend_root_acl_probe().await;
    for branches in [1, 8] {
        for use_link in [false, true] {
            let root = tempfile::tempdir().expect("fixture");
            let src = root.path().join("source");
            std::fs::create_dir(&src).expect("source root");
            let mut config = common::filegen::FileGenConfig::new(&src, vec![branches], 3, 32);
            config.leaf_files = true;
            common::filegen::filegen(&PROGRESS, &config)
                .await
                .expect("input tree");
            let mut counts = Vec::new();
            for overwrite in [false, true] {
                let mut settings = default_copy_settings();
                settings.overwrite = overwrite;
                let dst = root.path().join(format!("destination-{overwrite}"));
                let sink = install_sink();
                if use_link {
                    let settings = link::Settings {
                        copy_settings: settings,
                        update_compare: common::filecmp::MetadataCmpSettings::default(),
                        update_exclusive: false,
                        preserve: preserve::preserve_none(),
                        filter: None,
                        dry_run: None,
                    };
                    link::link(&PROGRESS, root.path(), &src, &dst, &None, &settings, false)
                        .await
                        .expect("fresh link");
                } else {
                    copy::copy(
                        &PROGRESS,
                        &src,
                        &dst,
                        &settings,
                        &preserve::preserve_none(),
                        false,
                    )
                    .await
                    .expect("fresh copy");
                }
                congestion::clear_sample_sink();
                counts.push((
                    sink.metadata_count_for(congestion::Side::Source),
                    sink.metadata_count_for(congestion::Side::Destination),
                ));
            }
            assert_eq!(
                counts[1].0 - counts[0].0,
                if use_link { 0 } else { 2 },
                "root preparation must not scale with input entries: link={use_link}, branches={branches}"
            );
            assert_eq!(
                counts[0].1, counts[1].1,
                "fresh output must need no extra destination probes"
            );
        }
    }
}
