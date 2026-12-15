//! Observes both remote `--delete` attempts on one FUSE mount. The backing tree supplies the
//! initial file sizes and the contents remaining at each master result.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use common::filter::FilterSettings;
use serde_json::json;

use super::{
    EIO_DIAGNOSTICS, FaultFuseMount, FaultRule, RemoteCopyOptions, assert_remote_error_contains,
    build_runtime, remote_error_summary, run_remote_copy_with_options, tla_trace_output,
};

fn backing_files(dst: &Path) -> anyhow::Result<BTreeMap<String, Vec<u8>>> {
    let child = dst.join("child");
    let mut files = BTreeMap::new();
    for dir in [dst, &child] {
        assert!(
            fs::symlink_metadata(dir)?.is_dir(),
            "lost directory {dir:?}"
        );
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path != child {
                assert!(entry.file_type()?.is_file(), "unexpected entry {path:?}");
                let name = path
                    .strip_prefix(dst)?
                    .to_str()
                    .expect("UTF-8 fixture name");
                files.insert(name.to_owned(), fs::read(&path)?);
            }
        }
    }
    Ok(files)
}

type DeletePassResult = (
    anyhow::Result<common::copy::Summary>,
    Vec<(String, Option<i32>)>,
    BTreeMap<String, Vec<u8>>,
);

struct DeleteRetryObserver<'a> {
    runtime: &'a tokio::runtime::Runtime,
    fuse: &'a FaultFuseMount,
    src: &'a Path,
    dst: &'a Path,
    backing: &'a Path,
    options: RemoteCopyOptions,
    events: Vec<serde_json::Value>,
    seen_hits: usize,
}

impl DeleteRetryObserver<'_> {
    fn run_pass(&mut self) -> anyhow::Result<DeletePassResult> {
        let result = self
            .runtime
            .block_on(run_remote_copy_with_options(
                self.src,
                self.dst,
                self.options.clone(),
            ))?
            .result;
        let hits = self.fuse.fault_hits();
        let mut unlinks = Vec::new();
        for hit in &hits[self.seen_hits..] {
            assert_eq!(hit.op, "unlink");
            let file = hit.path.strip_prefix("dst/").expect("destination unlink");
            self.events
                .push(json!({ "op": "Unlink", "file": file, "ok": hit.errno.is_none() }));
            unlinks.push((file.to_owned(), hit.errno));
        }
        self.seen_hits = hits.len();
        let disk = backing_files(self.backing)?;
        let summary = match &result {
            Ok(summary) => *summary,
            Err(err) => remote_error_summary(err),
        };
        self.events.push(json!({
            "op": "RunResult",
            "ok": result.is_ok(),
            "files_removed": summary.rm_summary.files_removed,
            "bytes_removed": summary.rm_summary.bytes_removed,
            "present": disk.keys().collect::<Vec<_>>(),
        }));
        Ok((result, unlinks, disk))
    }
}

#[test]
#[ignore = "requires FUSE (/dev/fuse + fusermount3); run via `just test-fuse-faults`"]
fn remote_delete_retries_only_remaining_entries_after_partial_prune() -> anyhow::Result<()> {
    let src = tempfile::tempdir()?;
    fs::create_dir(src.path().join("child"))?;
    // fail the second child unlink so either stale file can be enumerated first
    let fuse = FaultFuseMount::builder()
        .rule(
            FaultRule::errno("unlink", libc::EIO)
                .path_prefix("dst/child/")
                .skip(1)
                .count(1),
        )
        .rule(FaultRule::observe("unlink").path_prefix("dst/"))
        .mount()?;
    let backing = fuse.backing().join("dst");
    fs::create_dir_all(backing.join("child"))?;
    fs::write(backing.join("child/a"), b"aaa")?;
    fs::write(backing.join("child/b"), b"bbbbb")?;
    fs::write(backing.join("child/protected"), b"exclude sentinel")?;
    fs::write(backing.join("ancestor"), b"ancestor entry")?;
    let mut expected_disk = backing_files(&backing)?;
    let sizes: BTreeMap<_, _> = expected_disk
        .iter()
        .map(|(name, data)| (name.clone(), data.len() as u64))
        .collect();
    let mut filter = FilterSettings::new();
    filter.add_exclude("/child/protected")?;
    let options = RemoteCopyOptions {
        overwrite: true,
        delete: true,
        filter: Some(filter),
        ..Default::default()
    };
    let runtime = build_runtime()?;
    let dst = fuse.path().join("dst");
    let mut observer = DeleteRetryObserver {
        runtime: &runtime,
        fuse: &fuse,
        src: src.path(),
        dst: &dst,
        backing: &backing,
        options,
        events: Vec::new(),
        seen_hits: 0,
    };
    let (first, first_unlinks, first_disk) = observer.run_pass()?;
    let (retry, retry_unlinks, retry_disk) = observer.run_pass()?;
    let scenario = "partial_child_prune_then_retry";
    tla_trace_output::write_trace_if_enabled(
        "delete-retry",
        scenario,
        &json!({
            "spec": "DeleteRetry",
            "scenario": scenario,
            "files": sizes,
            "events": observer.events,
        }),
    );
    let err = first.expect_err("child unlink EIO should fail the first run");
    assert_remote_error_contains(&err, EIO_DIAGNOSTICS);
    let [(removed, None), (failed, Some(libc::EIO))] = first_unlinks.as_slice() else {
        panic!("expected one successful unlink followed by EIO, got {first_unlinks:?}");
    };
    assert_eq!(
        BTreeSet::from([removed.as_str(), failed.as_str()]),
        BTreeSet::from(["child/a", "child/b"]),
    );
    expected_disk.remove(removed);
    assert_eq!(
        first_disk, expected_disk,
        "backing files after partial prune"
    );
    let partial = remote_error_summary(&err).rm_summary;
    assert_eq!(
        (partial.files_removed, partial.bytes_removed),
        (1, sizes[removed])
    );
    let retried = retry?.rm_summary;
    assert_eq!(
        retry_unlinks,
        [(failed.clone(), None), ("ancestor".to_owned(), None)]
    );
    expected_disk.remove(failed);
    expected_disk.remove("ancestor");
    assert_eq!(retry_disk, expected_disk, "backing files after retry");
    assert_eq!(
        (retried.files_removed, retried.bytes_removed),
        (2, sizes[failed] + sizes["ancestor"])
    );
    Ok(())
}
