//! Mount-backed filesystem edge conditions (`ENOSPC`, `EROFS`, `EXDEV`) and permission/`EPERM`
//! regressions across `rcp` (local and remote), `rrm`, `rlink`, `rcmp`, and `rchm`.
//!
//! Mount-namespace fixtures use [`mounts::isolated`] (`unshare --user --map-root-user --mount`
//! locally, or `sudo -n unshare --mount` when `RCP_TEST_MOUNT_SUDO=1` is set in CI) and stay
//! ignored during ordinary `just test` runs; run them with:
//!
//! ```bash
//! just test -p rcp-tools-rcp --test mount_edge_conditions --run-ignored only
//! ```
//!
//! The `sudo_*` tests run the tools unprivileged and use passwordless `sudo` solely to establish
//! root-owned foreign fixtures (sticky-bit directories and non-owned files) so the kernel enforces
//! real `EPERM` without `CAP_DAC_OVERRIDE` / `CAP_FOWNER`.

use std::io::Write as _;
use std::num::NonZeroUsize;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::Context as _;
use common::{chmod, cmp, copy, copy_data, filecmp, link, preserve, progress, rm};
use futures::future::BoxFuture;
use rcp_tools_rcp::master_session::{
    ConnectionCeiling, DaemonHandle, InitialTopology, MasterRemoteRequest, MasterSessionOutcome,
    MasterSessionPlan, OpenedTunnels, RemoteBackend, RemoteConcurrencyPolicy, RemoteTransport,
    SpawnedDaemon, TunnelRequest, run_master_session,
};
use remote::protocol::{PeerIdentity, RcpdConfig, RcpdFilesInFlight, RcpdRole};
use remote::streams::{BoxedRead, BoxedWrite};
use tokio::io::AsyncReadExt as _;

#[path = "../../common/tests/support/mounts.rs"]
mod mounts;
use mounts::{BindMount, TmpfsMount};

static PROGRESS: LazyLock<progress::Progress> = LazyLock::new(progress::Progress::new);

const REMOTE_TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn has_os_error(error: &anyhow::Error, expected: i32) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io_err| io_err.raw_os_error() == Some(expected))
    })
}

fn has_any_os_error(error: &anyhow::Error, expected: &[i32]) -> bool {
    expected.iter().any(|&code| has_os_error(error, code))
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
        local_copy_handoff: Default::default(),
        local_copy_buffer_retention_limit: Default::default(),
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

fn default_rm_settings() -> rm::Settings {
    rm::Settings {
        fail_early: false,
        filter: None,
        time_filter: None,
        dry_run: None,
    }
}

fn default_link_settings() -> link::Settings {
    link::Settings {
        copy_settings: default_copy_settings(),
        update_compare: default_compare_settings(),
        update_exclusive: false,
        preserve: preserve::preserve_none(),
        filter: None,
        dry_run: None,
    }
}

fn file_mode_chmod_settings(mode: u32, fail_early: bool, dry_run: bool) -> chmod::Settings {
    chmod::Settings {
        mode: chmod::ModeProgram {
            file: Some(chmod::ModeSpec::Octal(mode)),
            dir: None,
        },
        owner: Default::default(),
        group: Default::default(),
        no_setid: false,
        fail_early,
        defer_dir_changes: false,
        filter: None,
        time_filter: None,
        dry_run: dry_run.then_some(common::config::DryRunMode::Brief),
    }
}

fn write_filled_file(path: &Path, len: usize, fill: u8) -> std::io::Result<()> {
    let mut file = std::fs::File::create(path)?;
    let chunk = [fill; 64 * 1024];
    let mut remaining = len;
    while remaining > 0 {
        let to_write = remaining.min(chunk.len());
        file.write_all(&chunk[..to_write])?;
        remaining -= to_write;
    }
    file.flush()
}

fn write_sparse_file(path: &Path, head: &[u8], hole_len: u64, tail: &[u8]) -> std::io::Result<()> {
    use std::io::{Seek as _, SeekFrom};
    let mut file = std::fs::File::create(path)?;
    file.write_all(head)?;
    file.seek(SeekFrom::Current(
        i64::try_from(hole_len).expect("hole fits i64"),
    ))?;
    file.write_all(tail)?;
    file.flush()
}

fn build_runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?)
}

fn running_as_root() -> bool {
    // SAFETY: geteuid has no preconditions
    unsafe { libc::geteuid() == 0 }
}

fn passwordless_sudo_available() -> bool {
    let ok = std::process::Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .is_ok_and(|status| status.success());
    if !ok {
        eprintln!("Skipping test: passwordless sudo not available");
    }
    ok
}

fn require_unprivileged_with_sudo() -> anyhow::Result<bool> {
    let strict_ci = std::env::var_os("RCP_REQUIRE_ROOT_SSH").is_some_and(|v| v == "1");
    if running_as_root() {
        anyhow::ensure!(
            !strict_ci,
            "sudo-setup EPERM test must run unprivileged so the kernel enforces EPERM"
        );
        eprintln!("Skipping test: running as root bypasses EPERM checks");
        return Ok(false);
    }
    if !passwordless_sudo_available() {
        anyhow::ensure!(
            !strict_ci,
            "RCP_REQUIRE_ROOT_SSH is set, so passwordless sudo must be available"
        );
        return Ok(false);
    }
    Ok(true)
}

struct RestoreMode {
    path: PathBuf,
    permissions: std::fs::Permissions,
}

impl RestoreMode {
    fn set(path: &Path, mode: u32) -> std::io::Result<Self> {
        let permissions = std::fs::metadata(path)?.permissions();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
        Ok(Self {
            path: path.to_owned(),
            permissions,
        })
    }
}

impl Drop for RestoreMode {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.path, self.permissions.clone());
    }
}

struct SudoCleanupDir(PathBuf);

impl Drop for SudoCleanupDir {
    fn drop(&mut self) {
        let _ = std::process::Command::new("sudo")
            .args(["-n", "rm", "-rf", "--"])
            .arg(&self.0)
            .status();
    }
}

/// Spawns real `rcpd` subprocesses directly inside the current mount namespace so remote copy
/// orchestration (`master_session` + real loopback TCP/TLS + stdio framing) executes against
/// namespace-private mounts without relying on host `sshd`.
struct LocalRcpdBackend {
    rcpd_bin: PathBuf,
}

struct SubprocessDaemonHandle {
    child: tokio::process::Child,
    stderr_drain: remote::AbortOnDropTask<String>,
}

impl DaemonHandle for SubprocessDaemonHandle {
    fn wait(mut self: Box<Self>) -> BoxFuture<'static, anyhow::Result<()>> {
        Box::pin(async move {
            let status = self
                .child
                .wait()
                .await
                .context("failed waiting for local rcpd subprocess")?;
            let stderr_tail = self.stderr_drain.join().await.unwrap_or_default();
            if !status.success() {
                anyhow::bail!("rcpd exited with {status}: {stderr_tail}");
            }
            Ok(())
        })
    }
}

impl RemoteBackend for LocalRcpdBackend {
    fn probe_peer_identity(
        &self,
        _role: RcpdRole,
        _timeout: Duration,
    ) -> BoxFuture<'_, anyhow::Result<(PeerIdentity, Option<std::net::SocketAddr>)>> {
        Box::pin(async {
            Ok((
                PeerIdentity {
                    hostname: "localhost".to_owned(),
                    boot_id: Some("mount-edge-test-boot".to_owned()),
                    net_ns: None,
                    ssh_server_port: None,
                },
                None,
            ))
        })
    }

    fn disable_destination_agent_forward(&mut self) {}

    fn spawn_rcpd<'a>(
        &'a self,
        role: RcpdRole,
        config: &'a RcpdConfig,
        bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<SpawnedDaemon>> {
        let rcpd_bin = self.rcpd_bin.clone();
        let mut args = vec!["--role".to_owned(), role.to_string()];
        args.extend(config.to_args());
        if let Some(ip) = bind_ip {
            args.push("--bind-ip".to_owned());
            args.push(ip.to_owned());
        }
        Box::pin(async move {
            let mut cmd = tokio::process::Command::new(&rcpd_bin);
            cmd.kill_on_drop(true)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .args(&args);
            let mut child = cmd
                .spawn()
                .with_context(|| format!("failed spawning rcpd ({role}) at {rcpd_bin:?}"))?;
            let stderr = child.stderr.take().context("rcpd stderr unavailable")?;
            let mut stderr_reader = tokio::io::BufReader::new(stderr);
            let readiness = tokio::time::timeout(
                Duration::from_secs(10),
                remote::read_rcpd_startup_record(&mut stderr_reader),
            )
            .await
            .context("timed out waiting for rcpd readiness record")??;
            let stdin: BoxedWrite = Box::new(child.stdin.take().context("rcpd stdin unavailable")?);
            let stdout: BoxedRead =
                Box::new(child.stdout.take().context("rcpd stdout unavailable")?);
            let stderr_drain = remote::AbortOnDropTask::new(tokio::spawn(async move {
                let mut buf = Vec::new();
                let _ = stderr_reader.read_to_end(&mut buf).await;
                String::from_utf8_lossy(&buf).into_owned()
            }));
            Ok(SpawnedDaemon {
                readiness,
                stdin,
                stdout,
                handle: Box::new(SubprocessDaemonHandle {
                    child,
                    stderr_drain,
                }),
            })
        })
    }

    fn open_tunnels(
        &self,
        _request: TunnelRequest,
    ) -> BoxFuture<'_, anyhow::Result<OpenedTunnels>> {
        Box::pin(async { anyhow::bail!("tunnels are unused in loopback mount tests") })
    }
}

async fn run_remote_copy(
    src: &Path,
    dst: &Path,
    fail_early: bool,
    overwrite: bool,
    preserve: preserve::Settings,
) -> anyhow::Result<MasterSessionOutcome> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let max_connections = NonZeroUsize::new(4).expect("nonzero");
    let pending_writes_multiplier = NonZeroUsize::new(4).expect("nonzero");
    let tcp = remote::TcpConfig {
        port_ranges: None,
        conn_timeout_sec: 10,
        network_profile: remote::NetworkProfile::Datacenter,
        buffer_size: Some(64 * 1024),
        buffer_retention_limit: Some(64 * 1024),
        keepalive_sec: 30,
    };
    let rcpd = RcpdConfig {
        verbose: 0,
        fail_early,
        preview_only: false,
        max_workers: 2,
        max_blocking_threads: 4,
        files_in_flight: RcpdFilesInFlight::Automatic,
        ops_throttle: 0,
        iops_throttle: 0,
        chunk_size: 0,
        auto_meta: None,
        auto_meta_histogram: false,
        auto_meta_histogram_log: None,
        auto_meta_histogram_interval: Duration::from_secs(60),
        dereference: false,
        require_toctou_safe: false,
        overwrite,
        overwrite_compare: "size,mtime".to_owned(),
        overwrite_manifest_max_entries: remote::protocol::DEFAULT_OVERWRITE_MANIFEST_MAX_ENTRIES,
        overwrite_filter: None,
        ignore_existing: false,
        skip_specials: false,
        debug_log_prefix: None,
        port_ranges: None,
        progress: false,
        progress_delay: None,
        remote_copy_conn_timeout_sec: 10,
        remote_keepalive_sec: 30,
        network_profile: remote::NetworkProfile::Datacenter,
        buffer_size: Some(64 * 1024),
        buffer_retention_limit: Some(64 * 1024),
        max_connections: max_connections.get(),
        pending_writes_multiplier: pending_writes_multiplier.get(),
        chrome_trace_prefix: None,
        timings_prefix: None,
        timings_detail: false,
        flamegraph_prefix: None,
        profile_level: None,
        tokio_console: false,
        tokio_console_port: None,
        encryption: true,
        ssh_tunnels: 0,
    };
    let plan = MasterSessionPlan {
        src_host: "127.0.0.1".to_owned(),
        src_path: src.to_path_buf(),
        dst_host: "127.0.0.1".to_owned(),
        dst_path: dst.to_path_buf(),
        source_is_local: false,
        initial_topology: InitialTopology::SameHostSharedSession,
        transport: RemoteTransport::Tcp,
        no_encryption: false,
        bind_ip: Some("127.0.0.1".to_owned()),
        port_ranges_configured: false,
        ssh_tunnels: None,
        remote_direct_probe_timeout_sec: 3,
        dry_run: None,
        preserve,
        resolved_src_ssh: None,
        resolved_dst_ssh: None,
        request: MasterRemoteRequest {
            tcp,
            rcpd,
            filter: None,
            connection_ceiling: ConnectionCeiling::from_arg(Some(max_connections)),
            pending_writes_multiplier,
            concurrency_policy: RemoteConcurrencyPolicy::Automatic,
        },
    };
    let mut backend = LocalRcpdBackend {
        rcpd_bin: PathBuf::from(env!("CARGO_BIN_EXE_rcpd")),
    };
    tokio::time::timeout(REMOTE_TEST_TIMEOUT, run_master_session(plan, &mut backend))
        .await
        .context("remote copy timed out (possible teardown hang)")
}

// ── Group 1: ENOSPC (data blocks exhausted) ───────────────────────────────────

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_blocks_local_copy_reports_storage_full_and_continues_for_zero_block_siblings()
-> anyhow::Result<()> {
    if !mounts::isolated(
        "enospc_blocks_local_copy_reports_storage_full_and_continues_for_zero_block_siblings",
    )? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let src = root.path().join("src");
        let dst_mount = root.path().join("dst_mount");
        std::fs::create_dir_all(&src)?;
        std::fs::create_dir_all(&dst_mount)?;
        // 256 KiB tmpfs cannot hold a 512 KiB dense file, while a 0-byte sibling needs 0 blocks
        let _mount = TmpfsMount::new(&dst_mount, Some("size=256k"))?;
        write_filled_file(&src.join("oversized.bin"), 512 * 1024, 0xAB)?;
        std::fs::write(src.join("empty_a.txt"), b"")?;
        std::fs::write(src.join("empty_b.txt"), b"")?;
        let dst = dst_mount.join("out");
        let err = copy::copy(
            &PROGRESS,
            &src,
            &dst,
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("copy exceeding tmpfs block capacity must fail");
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected ENOSPC in error chain, got: {:#}",
            err.source
        );
        // the failed oversized file must not be counted, while the two 0-block siblings succeed
        assert_eq!(err.summary.files_copied, 2, "{:?}", err.summary);
        assert_eq!(std::fs::read(dst.join("empty_a.txt"))?, b"");
        assert_eq!(std::fs::read(dst.join("empty_b.txt"))?, b"");
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_blocks_local_copy_fail_early_and_reflink_modes() -> anyhow::Result<()> {
    if !mounts::isolated("enospc_blocks_local_copy_fail_early_and_reflink_modes")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        for reflink in [copy_data::ReflinkMode::Auto, copy_data::ReflinkMode::Never] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst_mount = root.path().join("dst_mount");
            std::fs::create_dir_all(&src)?;
            std::fs::create_dir_all(&dst_mount)?;
            let _mount = TmpfsMount::new(&dst_mount, Some("size=256k"))?;
            write_filled_file(&src.join("too_big.bin"), 512 * 1024, 0x5A)?;
            let mut settings = default_copy_settings();
            settings.fail_early = true;
            settings.reflink = reflink;
            let err = copy::copy(
                &PROGRESS,
                &src.join("too_big.bin"),
                &dst_mount.join("too_big.bin"),
                &settings,
                &preserve::preserve_none(),
                false,
            )
            .await
            .expect_err("oversized single-file copy must fail with ENOSPC");
            assert!(
                has_os_error(&err.source, libc::ENOSPC),
                "expected ENOSPC for reflink={reflink:?}, got: {:#}",
                err.source
            );
            assert_eq!(err.summary.files_copied, 0);
        }
        // verify the real rcp CLI renders the ENOSPC root cause on stderr and exits non-zero
        {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src.bin");
            let dst_mount = root.path().join("dst_mount");
            std::fs::create_dir_all(&dst_mount)?;
            let _mount = TmpfsMount::new(&dst_mount, Some("size=256k"))?;
            write_filled_file(&src, 512 * 1024, 0x99)?;
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_rcp"))
                .arg(&src)
                .arg(dst_mount.join("dst.bin"))
                .output()?;
            assert!(!output.status.success(), "rcp CLI must fail on ENOSPC");
            let combined = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                combined.contains("No space left on device") || combined.contains("ENOSPC"),
                "rcp CLI must report ENOSPC, got: {combined}"
            );
        }
        // a sparse file with >1 MiB logical size but only 32 KiB of real data fits on a 256 KiB
        // tmpfs when copied through the sparse-aware userspace path (--reflink=never)
        let root = tempfile::tempdir()?;
        let src_mount = root.path().join("src_mount");
        let dst_mount = root.path().join("dst_mount");
        std::fs::create_dir_all(&src_mount)?;
        std::fs::create_dir_all(&dst_mount)?;
        let _src_m = TmpfsMount::new(&src_mount, Some("size=4m"))?;
        let _dst_m = TmpfsMount::new(&dst_mount, Some("size=256k"))?;
        let head = vec![0x11u8; 16 * 1024];
        let tail = vec![0x22u8; 16 * 1024];
        let sparse_src = src_mount.join("sparse.bin");
        write_sparse_file(&sparse_src, &head, 1024 * 1024, &tail)?;
        let sparse_dst = dst_mount.join("sparse.bin");
        let mut settings = default_copy_settings();
        settings.reflink = copy_data::ReflinkMode::Never;
        let summary = copy::copy(
            &PROGRESS,
            &sparse_src,
            &sparse_dst,
            &settings,
            &preserve::preserve_none(),
            false,
        )
        .await
        .map_err(|err| err.source)?;
        assert_eq!(summary.files_copied, 1);
        let meta = std::fs::metadata(&sparse_dst)?;
        assert_eq!(meta.len(), (16 * 1024 + 1024 * 1024 + 16 * 1024) as u64);
        assert!(
            meta.blocks() * 512 < 256 * 1024,
            "sparse copy must preserve hole allocation, blocks={}",
            meta.blocks()
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_blocks_remote_copy_reports_error_and_tears_down_cleanly() -> anyhow::Result<()> {
    if !mounts::isolated("enospc_blocks_remote_copy_reports_error_and_tears_down_cleanly")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        for fail_early in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst_mount = root.path().join("dst_mount");
            std::fs::create_dir_all(&src)?;
            std::fs::create_dir_all(&dst_mount)?;
            let _mount = TmpfsMount::new(&dst_mount, Some("size=256k"))?;
            write_filled_file(&src.join("big.bin"), 768 * 1024, 0xCC)?;
            std::fs::write(src.join("tiny.txt"), b"")?;
            let outcome = run_remote_copy(
                &src,
                &dst_mount.join("out"),
                fail_early,
                false,
                preserve::preserve_none(),
            )
            .await?;
            let err = outcome
                .result
                .expect_err("remote copy into full tmpfs must fail");
            let rendered = format!("{err:#}");
            assert!(
                rendered.contains("No space left on device") || rendered.contains("ENOSPC"),
                "expected ENOSPC diagnostic for fail_early={fail_early}, got: {rendered}"
            );
        }
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_blocks_rlink_update_hardlinks_unchanged_and_fails_oversized_copy() -> anyhow::Result<()> {
    if !mounts::isolated("enospc_blocks_rlink_update_hardlinks_unchanged_and_fails_oversized_copy")?
    {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let snap_mount = root.path().join("snap_mount");
        let update_dir = root.path().join("update");
        std::fs::create_dir_all(&snap_mount)?;
        std::fs::create_dir_all(&update_dir)?;
        let _mount = TmpfsMount::new(&snap_mount, Some("size=256k"))?;
        let src = snap_mount.join("prev");
        let dst = snap_mount.join("next");
        std::fs::create_dir_all(&src)?;
        // unchanged file shares inode via hard link (0 new data blocks); oversized update exceeds
        // the 256 KiB tmpfs when rlink delegates its copy
        std::fs::write(src.join("same.txt"), b"unchanged payload")?;
        std::fs::write(update_dir.join("same.txt"), b"unchanged payload")?;
        let mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        filetime::set_file_mtime(src.join("same.txt"), mtime)?;
        filetime::set_file_mtime(update_dir.join("same.txt"), mtime)?;
        std::fs::write(src.join("grow.bin"), b"small")?;
        write_filled_file(&update_dir.join("grow.bin"), 512 * 1024, 0xEE)?;
        let settings = default_link_settings();
        let err = link::link(
            &PROGRESS,
            &snap_mount,
            &src,
            &dst,
            &Some(update_dir.clone()),
            &settings,
            false,
        )
        .await
        .expect_err("rlink --update copying oversized file into small tmpfs must fail");
        assert!(
            has_os_error(&err.source, libc::ENOSPC),
            "expected ENOSPC in rlink --update error chain, got: {:#}",
            err.source
        );
        assert_eq!(err.summary.hard_links_created, 1, "{:?}", err.summary);
        assert_eq!(
            std::fs::metadata(src.join("same.txt"))?.ino(),
            std::fs::metadata(dst.join("same.txt"))?.ino(),
            "unchanged file must still be hard-linked from prev snapshot"
        );
        assert_eq!(
            std::fs::read(src.join("grow.bin"))?,
            b"small",
            "previous snapshot must remain untouched"
        );
        anyhow::Ok(())
    })
}

// ── Group 2: ENOSPC (inodes exhausted) ────────────────────────────────────────

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_inodes_local_copy_fails_at_creation_with_storage_full() -> anyhow::Result<()> {
    if !mounts::isolated("enospc_inodes_local_copy_fails_at_creation_with_storage_full")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        for fail_early in [false, true] {
            let root = tempfile::tempdir()?;
            let src = root.path().join("src");
            let dst_mount = root.path().join("dst_mount");
            std::fs::create_dir_all(&src)?;
            std::fs::create_dir_all(&dst_mount)?;
            // ample data blocks (4 MiB) but only 6 total inodes (root takes 1, dst dir takes 1 ->
            // at most 4 children can be created)
            let _mount = TmpfsMount::new(&dst_mount, Some("size=4m,nr_inodes=6"))?;
            for i in 0..15 {
                std::fs::write(src.join(format!("f{i:02}.txt")), b"tiny")?;
            }
            let mut settings = default_copy_settings();
            settings.fail_early = fail_early;
            let err = copy::copy(
                &PROGRESS,
                &src,
                &dst_mount.join("out"),
                &settings,
                &preserve::preserve_none(),
                false,
            )
            .await
            .expect_err("copy exceeding tmpfs inode limit must fail");
            assert!(
                has_os_error(&err.source, libc::ENOSPC),
                "expected ENOSPC on inode exhaustion (fail_early={fail_early}), got: {:#}",
                err.source
            );
            if fail_early {
                assert!(
                    (0..=4).contains(&err.summary.files_copied),
                    "at most 4 files fit in nr_inodes=6, summary={:?}",
                    err.summary
                );
            } else {
                assert_eq!(
                    err.summary.files_copied, 4,
                    "all 4 free inodes should be populated before ENOSPC, summary={:?}",
                    err.summary
                );
            }
        }
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn enospc_inodes_remote_copy_drains_and_tears_down_cleanly() -> anyhow::Result<()> {
    if !mounts::isolated("enospc_inodes_remote_copy_drains_and_tears_down_cleanly")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let src = root.path().join("src");
        let dst_mount = root.path().join("dst_mount");
        std::fs::create_dir_all(&src)?;
        std::fs::create_dir_all(&dst_mount)?;
        let _mount = TmpfsMount::new(&dst_mount, Some("size=4m,nr_inodes=6"))?;
        for i in 0..12 {
            write_filled_file(&src.join(format!("item_{i:02}.bin")), 8 * 1024, i as u8)?;
        }
        let outcome = run_remote_copy(
            &src,
            &dst_mount.join("out"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let err = outcome
            .result
            .expect_err("remote copy exceeding destination inode limit must fail");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("No space left on device") || rendered.contains("ENOSPC"),
            "expected ENOSPC diagnostic on remote inode exhaustion, got: {rendered}"
        );
        // verify every file that did get an inode has complete, uncorrupted contents
        let out_dir = dst_mount.join("out");
        let mut intact = 0usize;
        for entry in std::fs::read_dir(&out_dir)? {
            let entry = entry?;
            let data = std::fs::read(entry.path())?;
            assert_eq!(
                data.len(),
                8 * 1024,
                "copied file {:?} truncated",
                entry.path()
            );
            intact += 1;
        }
        assert!(
            (1..=4).contains(&intact),
            "expected 1..=4 intact files before inode exhaustion, found {intact}"
        );
        anyhow::Ok(())
    })
}

// ── Group 3: EROFS (read-only mounted filesystem) ─────────────────────────────

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn erofs_mutating_tools_fail_with_erofs_and_dry_run_succeeds() -> anyhow::Result<()> {
    if !mounts::isolated("erofs_mutating_tools_fail_with_erofs_and_dry_run_succeeds")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let src = root.path().join("src");
        let ro_mount = root.path().join("ro_mount");
        std::fs::create_dir_all(&src)?;
        std::fs::create_dir_all(&ro_mount)?;
        std::fs::write(src.join("new.txt"), b"incoming")?;
        std::fs::write(src.join("existing.txt"), b"replacement")?;
        let mount = TmpfsMount::new(&ro_mount, Some("size=4m"))?;
        let ro_tree = ro_mount.join("tree");
        let ro_locked_dir = ro_tree.join("locked");
        std::fs::create_dir_all(&ro_locked_dir)?;
        std::fs::write(ro_tree.join("existing.txt"), b"original")?;
        std::fs::write(ro_tree.join("extra.txt"), b"extra")?;
        std::fs::write(ro_locked_dir.join("inner.txt"), b"inner")?;
        symlink("existing.txt", ro_tree.join("sym"))?;
        // explicit 0o644 ensures rchm targeting 0o600 is never a no-op under umask 077
        std::fs::set_permissions(
            ro_tree.join("existing.txt"),
            std::fs::Permissions::from_mode(0o644),
        )?;
        // 0o555 subdir ensures rrm exercises its chmod_via_proc_fd(0o700) path against EROFS
        std::fs::set_permissions(&ro_locked_dir, std::fs::Permissions::from_mode(0o555))?;
        mount.remount_readonly()?;
        // 1. copy (fresh, overwrite, and delete) must fail with EROFS
        let err = copy::copy(
            &PROGRESS,
            &src,
            &ro_mount.join("fresh_dst"),
            &default_copy_settings(),
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("copy into EROFS must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        assert_eq!(err.summary.files_copied, 0);
        let mut overwrite_delete = default_copy_settings();
        overwrite_delete.overwrite = true;
        overwrite_delete.delete = Some(copy::DeleteSettings {
            delete_excluded: false,
        });
        let err = copy::copy(
            &PROGRESS,
            &src,
            &ro_tree,
            &overwrite_delete,
            &preserve::preserve_none(),
            false,
        )
        .await
        .expect_err("copy --overwrite --delete into EROFS must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        // 2. rrm on file and directory tree (including 0o555 subdir) must fail with EROFS
        let err = rm::rm(
            &PROGRESS,
            &ro_tree.join("existing.txt"),
            &default_rm_settings(),
        )
        .await
        .expect_err("rrm on EROFS file must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        assert_eq!(err.summary.files_removed, 0);
        let err = rm::rm(&PROGRESS, &ro_tree, &default_rm_settings())
            .await
            .expect_err("rrm on EROFS tree must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        assert_eq!(err.summary.files_removed, 0);
        assert_eq!(err.summary.directories_removed, 0);
        // 3. rlink on same EROFS mount must fail with EROFS (not EXDEV)
        let err = link::link(
            &PROGRESS,
            &ro_mount,
            &ro_tree.join("existing.txt"),
            &ro_mount.join("linked.txt"),
            &None,
            &default_link_settings(),
            false,
        )
        .await
        .expect_err("rlink on EROFS must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        assert_eq!(err.summary.hard_links_created, 0);
        // 4. rchm on EROFS must fail with EROFS
        let err = chmod::chmod(
            &PROGRESS,
            &ro_tree,
            &file_mode_chmod_settings(0o600, false, false),
        )
        .await
        .expect_err("rchm on EROFS must fail");
        assert!(has_os_error(&err.source, libc::EROFS), "{:#}", err.source);
        // 5. dry-run across copy, rm, link, and chmod must succeed without mutating
        let mut dry_copy = overwrite_delete;
        dry_copy.dry_run = Some(common::config::DryRunMode::Brief);
        copy::copy(
            &PROGRESS,
            &src,
            &ro_tree,
            &dry_copy,
            &preserve::preserve_none(),
            false,
        )
        .await
        .map_err(|err| err.source)?;
        let mut dry_rm = default_rm_settings();
        dry_rm.dry_run = Some(common::config::DryRunMode::Brief);
        rm::rm(&PROGRESS, &ro_tree, &dry_rm)
            .await
            .map_err(|err| err.source)?;
        let mut dry_link = default_link_settings();
        dry_link.dry_run = Some(common::config::DryRunMode::Brief);
        link::link(
            &PROGRESS,
            &ro_mount,
            &ro_tree.join("existing.txt"),
            &ro_mount.join("linked.txt"),
            &None,
            &dry_link,
            false,
        )
        .await
        .map_err(|err| err.source)?;
        chmod::chmod(
            &PROGRESS,
            &ro_tree,
            &file_mode_chmod_settings(0o600, false, true),
        )
        .await
        .map_err(|err| err.source)?;
        // verify the real rcp CLI surfaces EROFS on stderr and exits non-zero
        let cli_output = std::process::Command::new(env!("CARGO_BIN_EXE_rcp"))
            .arg(&src)
            .arg(ro_mount.join("cli_dst"))
            .output()?;
        assert!(!cli_output.status.success(), "rcp CLI must fail on EROFS");
        let cli_combined = format!(
            "{}{}",
            String::from_utf8_lossy(&cli_output.stdout),
            String::from_utf8_lossy(&cli_output.stderr)
        );
        assert!(
            cli_combined.contains("Read-only file system") || cli_combined.contains("EROFS"),
            "rcp CLI must report EROFS, got: {cli_combined}"
        );
        // verify the read-only tree is completely unchanged
        assert_eq!(std::fs::read(ro_tree.join("existing.txt"))?, b"original");
        assert_eq!(std::fs::read(ro_tree.join("extra.txt"))?, b"extra");
        assert_eq!(std::fs::read(ro_locked_dir.join("inner.txt"))?, b"inner");
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn erofs_read_operations_and_remote_copy_behave_cleanly() -> anyhow::Result<()> {
    if !mounts::isolated("erofs_read_operations_and_remote_copy_behave_cleanly")? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let ro_mount = root.path().join("ro_mount");
        let rw_dst = root.path().join("rw_dst");
        std::fs::create_dir_all(&ro_mount)?;
        std::fs::create_dir_all(&rw_dst)?;
        let mount = TmpfsMount::new(&ro_mount, Some("size=4m"))?;
        let ro_src = ro_mount.join("src");
        std::fs::create_dir_all(ro_src.join("sub"))?;
        std::fs::write(ro_src.join("a.txt"), b"hello from erofs")?;
        std::fs::write(ro_src.join("sub/b.txt"), b"nested payload")?;
        symlink("a.txt", ro_src.join("link"))?;
        std::fs::set_permissions(ro_src.join("a.txt"), std::fs::Permissions::from_mode(0o640))?;
        mount.remount_readonly()?;
        // 1. local copy reading from EROFS source succeeds with --preserve-settings=all
        let local_out = rw_dst.join("local_out");
        let summary = copy::copy(
            &PROGRESS,
            &ro_src,
            &local_out,
            &default_copy_settings(),
            &preserve::preserve_all(),
            false,
        )
        .await
        .map_err(|err| err.source)?;
        assert_eq!(summary.files_copied, 2);
        assert_eq!(summary.symlinks_created, 1);
        assert_eq!(std::fs::read(local_out.join("a.txt"))?, b"hello from erofs");
        assert_eq!(
            std::fs::metadata(local_out.join("a.txt"))?
                .permissions()
                .mode()
                & 0o777,
            0o640
        );
        // 2. rcmp comparing EROFS source against copied destination succeeds with 0 mismatches
        let log = cmp::LogWriter::new(None, false, common::OutputFormat::Json).await?;
        let cmp_settings = cmp::Settings {
            compare: cmp::ObjSettings::default(),
            fail_early: true,
            exit_early: false,
            expand_missing: false,
            filter: None,
        };
        let cmp_summary = cmp::cmp(&PROGRESS, &ro_src, &local_out, &log, &cmp_settings).await?;
        for (_, counts) in &cmp_summary.mismatch {
            for (result, &count) in counts {
                if !matches!(result, cmp::CompareResult::Same) && count > 0 {
                    anyhow::bail!("unexpected mismatch {result:?}: {count}");
                }
            }
        }
        // 3. remote copy reading from EROFS source succeeds cleanly
        let remote_out = rw_dst.join("remote_out");
        let outcome =
            run_remote_copy(&ro_src, &remote_out, true, false, preserve::preserve_all()).await?;
        let remote_summary = outcome.result?;
        assert_eq!(remote_summary.files_copied, 2);
        assert_eq!(remote_summary.symlinks_created, 1);
        assert_eq!(
            std::fs::read(remote_out.join("a.txt"))?,
            b"hello from erofs"
        );
        // 4. remote copy writing into EROFS destination fails cleanly with EROFS
        let outcome = run_remote_copy(
            &local_out,
            &ro_mount.join("cannot_write"),
            false,
            false,
            preserve::preserve_none(),
        )
        .await?;
        let err = outcome
            .result
            .expect_err("remote copy into EROFS destination must fail");
        let rendered = format!("{err:#}");
        assert!(
            rendered.contains("Read-only file system") || rendered.contains("EROFS"),
            "expected EROFS diagnostic from remote copy, got: {rendered}"
        );
        anyhow::Ok(())
    })
}

// ── Group 4: Cross-mount EXDEV ────────────────────────────────────────────────

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn exdev_rlink_fresh_and_overwrite_fail_without_destroying_existing_destination()
-> anyhow::Result<()> {
    if !mounts::isolated(
        "exdev_rlink_fresh_and_overwrite_fail_without_destroying_existing_destination",
    )? {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let mount_a = root.path().join("mount_a");
        let mount_b = root.path().join("mount_b");
        std::fs::create_dir_all(&mount_a)?;
        std::fs::create_dir_all(&mount_b)?;
        let _ma = TmpfsMount::new(&mount_a, Some("size=4m"))?;
        let _mb = TmpfsMount::new(&mount_b, Some("size=4m"))?;
        assert_ne!(
            std::fs::metadata(&mount_a)?.dev(),
            std::fs::metadata(&mount_b)?.dev(),
            "two distinct tmpfs mounts must have distinct st_dev"
        );
        let src = mount_a.join("src");
        std::fs::create_dir_all(&src)?;
        std::fs::write(src.join("a.txt"), b"from mount a")?;
        // fresh cross-mount rlink fails with EXDEV and leaves no partial destination file
        let dst_fresh = mount_b.join("dst_fresh");
        let err = link::link(
            &PROGRESS,
            &mount_a,
            &src,
            &dst_fresh,
            &None,
            &default_link_settings(),
            false,
        )
        .await
        .expect_err("cross-mount rlink must fail with EXDEV");
        assert!(has_os_error(&err.source, libc::EXDEV), "{:#}", err.source);
        assert_eq!(err.summary.hard_links_created, 0);
        assert!(!dst_fresh.join("a.txt").exists());
        // rlink --overwrite against a pre-existing destination on another mount must fail with
        // EXDEV WITHOUT unlinking or destroying the existing destination file
        let dst_existing = mount_b.join("dst_existing");
        std::fs::create_dir_all(&dst_existing)?;
        std::fs::write(dst_existing.join("a.txt"), b"precious existing content")?;
        let mut overwrite_settings = default_link_settings();
        overwrite_settings.copy_settings.overwrite = true;
        let err = link::link(
            &PROGRESS,
            &mount_a,
            &src,
            &dst_existing,
            &None,
            &overwrite_settings,
            false,
        )
        .await
        .expect_err("cross-mount rlink --overwrite must fail with EXDEV");
        assert!(has_os_error(&err.source, libc::EXDEV), "{:#}", err.source);
        assert_eq!(err.summary.hard_links_created, 0);
        assert_eq!(
            std::fs::read(dst_existing.join("a.txt"))?,
            b"precious existing content",
            "impossible cross-device overwrite must not destroy existing destination"
        );
        // rlink --overwrite when an existing directory tree occupies the target slot on another
        // mount must also fail with EXDEV WITHOUT recursively deleting that directory tree
        let dst_dir_target = mount_b.join("dst_dir_target");
        std::fs::create_dir_all(dst_dir_target.join("a.txt/nested"))?;
        std::fs::write(dst_dir_target.join("a.txt/nested/keep.txt"), b"keep tree")?;
        let err = link::link(
            &PROGRESS,
            &mount_a,
            &src,
            &dst_dir_target,
            &None,
            &overwrite_settings,
            false,
        )
        .await
        .expect_err("cross-mount rlink --overwrite over directory must fail with EXDEV");
        assert!(has_os_error(&err.source, libc::EXDEV), "{:#}", err.source);
        assert_eq!(
            std::fs::read(dst_dir_target.join("a.txt/nested/keep.txt"))?,
            b"keep tree",
            "impossible cross-device overwrite must not delete existing directory tree"
        );
        // same filesystem exposed via a separate bind mount (same st_dev, different mnt_id):
        // Linux linkat also rejects cross-bind-mount hard links with EXDEV, and --overwrite must
        // preserve the pre-existing file rather than unlinking it first
        let bind_target = mount_a.join("bind_dst");
        let bind_backing = mount_a.join("bind_backing");
        std::fs::create_dir_all(&bind_target)?;
        std::fs::create_dir_all(&bind_backing)?;
        std::fs::write(bind_backing.join("a.txt"), b"precious bind content")?;
        let _bind = BindMount::new(&bind_backing, &bind_target)?;
        assert_eq!(
            std::fs::metadata(&src)?.dev(),
            std::fs::metadata(&bind_target)?.dev(),
            "bind mount over the same tmpfs must share st_dev so the mnt_id check is exercised"
        );
        let err = link::link(
            &PROGRESS,
            &mount_a,
            &src,
            &bind_target,
            &None,
            &overwrite_settings,
            false,
        )
        .await
        .expect_err("cross-bind-mount rlink --overwrite must fail with EXDEV");
        assert!(has_os_error(&err.source, libc::EXDEV), "{:#}", err.source);
        assert_eq!(
            std::fs::read(bind_target.join("a.txt"))?,
            b"precious bind content",
            "impossible cross-bind-mount overwrite must not destroy existing destination"
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn exdev_rlink_update_snapshot_hardlinks_same_mount_and_copies_cross_mount() -> anyhow::Result<()> {
    if !mounts::isolated("exdev_rlink_update_snapshot_hardlinks_same_mount_and_copies_cross_mount")?
    {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        let root = tempfile::tempdir()?;
        let backup_mount = root.path().join("backup_mount");
        let live_mount = root.path().join("live_mount");
        std::fs::create_dir_all(&backup_mount)?;
        std::fs::create_dir_all(&live_mount)?;
        let _mb = TmpfsMount::new(&backup_mount, Some("size=4m"))?;
        let _ml = TmpfsMount::new(&live_mount, Some("size=4m"))?;
        assert_ne!(
            std::fs::metadata(&backup_mount)?.dev(),
            std::fs::metadata(&live_mount)?.dev()
        );
        // snapshot workflow: prev and next snapshots live on backup_mount; live tree lives on
        // live_mount. Unchanged files hard-link prev -> next; changed/new files copy live -> next
        let prev = backup_mount.join("snap_prev");
        let next = backup_mount.join("snap_next");
        let live = live_mount.join("live");
        std::fs::create_dir_all(&prev)?;
        std::fs::create_dir_all(&live)?;
        let shared_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        std::fs::write(prev.join("unchanged.txt"), b"same content")?;
        std::fs::write(live.join("unchanged.txt"), b"same content")?;
        filetime::set_file_mtime(prev.join("unchanged.txt"), shared_mtime)?;
        filetime::set_file_mtime(live.join("unchanged.txt"), shared_mtime)?;
        std::fs::write(prev.join("modified.txt"), b"old version")?;
        std::fs::write(live.join("modified.txt"), b"new updated content")?;
        std::fs::write(live.join("brand_new.txt"), b"fresh file")?;
        symlink("brand_new.txt", live.join("fresh_link"))?;
        let mut settings = default_link_settings();
        settings.preserve = preserve::preserve_all();
        let summary = link::link(
            &PROGRESS,
            &backup_mount,
            &prev,
            &next,
            &Some(live.clone()),
            &settings,
            false,
        )
        .await
        .map_err(|err| err.source)?;
        assert_eq!(summary.hard_links_created, 1, "{summary:?}");
        assert_eq!(summary.copy_summary.files_copied, 2, "{summary:?}");
        assert_eq!(summary.copy_summary.symlinks_created, 1, "{summary:?}");
        assert_eq!(
            std::fs::metadata(prev.join("unchanged.txt"))?.ino(),
            std::fs::metadata(next.join("unchanged.txt"))?.ino(),
            "unchanged file must share inode with prev snapshot on backup_mount"
        );
        assert_eq!(
            std::fs::read(next.join("modified.txt"))?,
            b"new updated content"
        );
        assert_eq!(std::fs::read(next.join("brand_new.txt"))?, b"fresh file");
        assert_eq!(
            std::fs::read_link(next.join("fresh_link"))?,
            Path::new("brand_new.txt")
        );
        anyhow::Ok(())
    })
}

#[test]
#[ignore = "requires unprivileged user/mount namespaces; see docs/testing.md"]
fn exdev_local_copy_falls_back_cleanly_preserving_data_sparse_and_metadata() -> anyhow::Result<()> {
    if !mounts::isolated("exdev_local_copy_falls_back_cleanly_preserving_data_sparse_and_metadata")?
    {
        return Ok(());
    }
    build_runtime()?.block_on(async {
        for reflink in [copy_data::ReflinkMode::Auto, copy_data::ReflinkMode::Never] {
            let root = tempfile::tempdir()?;
            let mount_a = root.path().join("mount_a");
            let mount_b = root.path().join("mount_b");
            std::fs::create_dir_all(&mount_a)?;
            std::fs::create_dir_all(&mount_b)?;
            let _ma = TmpfsMount::new(&mount_a, Some("size=4m"))?;
            let _mb = TmpfsMount::new(&mount_b, Some("size=4m"))?;
            let src = mount_a.join("src");
            let dst = mount_b.join("dst");
            std::fs::create_dir_all(src.join("sub"))?;
            write_filled_file(&src.join("regular.bin"), 128 * 1024, 0x3C)?;
            let head = vec![0x44u8; 8 * 1024];
            let tail = vec![0x55u8; 8 * 1024];
            write_sparse_file(&src.join("sparse.bin"), &head, 512 * 1024, &tail)?;
            symlink("regular.bin", src.join("sub/sym"))?;
            std::fs::set_permissions(
                src.join("regular.bin"),
                std::fs::Permissions::from_mode(0o640),
            )?;
            let mut settings = default_copy_settings();
            settings.reflink = reflink;
            let summary = copy::copy(
                &PROGRESS,
                &src,
                &dst,
                &settings,
                &preserve::preserve_all(),
                false,
            )
            .await
            .map_err(|err| err.source)?;
            assert_eq!(summary.files_copied, 2);
            assert_eq!(summary.symlinks_created, 1);
            assert_eq!(
                std::fs::read(src.join("regular.bin"))?,
                std::fs::read(dst.join("regular.bin"))?
            );
            assert_eq!(
                std::fs::metadata(dst.join("regular.bin"))?
                    .permissions()
                    .mode()
                    & 0o777,
                0o640
            );
            let sparse_meta = std::fs::metadata(dst.join("sparse.bin"))?;
            assert_eq!(sparse_meta.len(), (8 * 1024 + 512 * 1024 + 8 * 1024) as u64);
            assert!(
                sparse_meta.blocks() * 512 < 256 * 1024,
                "cross-mount sparse copy ({reflink:?}) must preserve holes, blocks={}",
                sparse_meta.blocks()
            );
            // cross-mount --overwrite replaces an existing destination file cleanly
            write_filled_file(&src.join("regular.bin"), 64 * 1024, 0x77)?;
            settings.overwrite = true;
            copy::copy(
                &PROGRESS,
                &src,
                &dst,
                &settings,
                &preserve::preserve_all(),
                false,
            )
            .await
            .map_err(|err| err.source)?;
            assert_eq!(
                std::fs::read(dst.join("regular.bin"))?,
                vec![0x77u8; 64 * 1024]
            );
        }
        anyhow::Ok(())
    })
}

// ── Group 5: Permission / EACCES / EPERM edge cases ───────────────────────────

#[tokio::test]
async fn eacces_unwritable_parent_and_unreadable_source_preserve_existing_destination()
-> anyhow::Result<()> {
    if running_as_root() {
        eprintln!("Skipping EACCES test when running as root (CAP_DAC_OVERRIDE bypasses mode)");
        return Ok(());
    }
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir_all(&src)?;
    std::fs::create_dir_all(&dst)?;
    std::fs::write(src.join("a.txt"), b"incoming replacement")?;
    std::fs::write(dst.join("a.txt"), b"original")?;
    // 1. copy and copy --overwrite into a 0o555 destination directory must fail with EACCES and
    // leave the pre-existing destination intact
    let _ro_dst = RestoreMode::set(&dst, 0o555)?;
    let err = copy::copy(
        &PROGRESS,
        &src.join("a.txt"),
        &dst.join("brand_new.txt"),
        &default_copy_settings(),
        &preserve::preserve_none(),
        false,
    )
    .await
    .expect_err("copy into 0o555 dir must fail with EACCES");
    assert!(has_os_error(&err.source, libc::EACCES), "{:#}", err.source);
    let mut overwrite = default_copy_settings();
    overwrite.overwrite = true;
    let err = copy::copy(
        &PROGRESS,
        &src.join("a.txt"),
        &dst.join("a.txt"),
        &overwrite,
        &preserve::preserve_none(),
        false,
    )
    .await
    .expect_err("copy --overwrite in 0o555 dir must fail with EACCES");
    assert!(has_os_error(&err.source, libc::EACCES), "{:#}", err.source);
    assert_eq!(std::fs::read(dst.join("a.txt"))?, b"original");
    drop(_ro_dst);
    // 2. unreadable source (0o000) under --overwrite must fail with EACCES BEFORE unlinking dst
    let _no_read = RestoreMode::set(&src.join("a.txt"), 0o000)?;
    let err = copy::copy(
        &PROGRESS,
        &src.join("a.txt"),
        &dst.join("a.txt"),
        &overwrite,
        &preserve::preserve_none(),
        false,
    )
    .await
    .expect_err("copy --overwrite with 0o000 source must fail with EACCES");
    assert!(has_os_error(&err.source, libc::EACCES), "{:#}", err.source);
    assert_eq!(
        std::fs::read(dst.join("a.txt"))?,
        b"original",
        "unreadable source must not unlink the existing destination"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires passwordless sudo"]
async fn sudo_sticky_bit_prevents_foreign_removal_and_overwrite() -> anyhow::Result<()> {
    if !require_unprivileged_with_sudo()? {
        return Ok(());
    }
    let root = SudoCleanupDir(tempfile::tempdir()?.keep());
    let sticky_dir = root.0.join("sticky");
    let src = root.0.join("src");
    let prune_src = root.0.join("prune_src");
    std::fs::create_dir_all(&sticky_dir)?;
    std::fs::create_dir_all(&src)?;
    std::fs::create_dir_all(&prune_src)?;
    std::fs::write(src.join("foreign.txt"), b"replacement content")?;
    std::fs::write(prune_src.join("keep.txt"), b"keep")?;
    let foreign = sticky_dir.join("foreign.txt");
    let foreign_extra = sticky_dir.join("foreign_extra.txt");
    let mine_rm = sticky_dir.join("mine_rm.txt");
    let mine_del = sticky_dir.join("mine_del.txt");
    std::fs::write(&foreign, b"owned by root")?;
    std::fs::write(&foreign_extra, b"extra owned by root")?;
    std::fs::write(&mine_rm, b"owned by user")?;
    std::fs::write(&mine_del, b"owned by user")?;
    // root owns both the sticky directory (0o1777) and the foreign files so the unprivileged user
    // can create/unlink their own files inside sticky_dir, while the kernel rejects unlinking
    // root's files with EPERM (sticky bit restriction)
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chown", "0:0"])
            .arg(&sticky_dir)
            .arg(&foreign)
            .arg(&foreign_extra)
            .status()?
            .success()
    );
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chmod", "1777"])
            .arg(&sticky_dir)
            .status()?
            .success()
    );
    // 1. copy --overwrite targeting foreign.txt fails with EPERM/EACCES and leaves foreign intact
    let mut overwrite = default_copy_settings();
    overwrite.overwrite = true;
    let err = copy::copy(
        &PROGRESS,
        &src.join("foreign.txt"),
        &foreign,
        &overwrite,
        &preserve::preserve_none(),
        false,
    )
    .await
    .expect_err("copy --overwrite over foreign file in sticky dir must fail");
    assert!(
        has_any_os_error(&err.source, &[libc::EPERM, libc::EACCES]),
        "{:#}",
        err.source
    );
    assert_eq!(std::fs::read(&foreign)?, b"owned by root");
    // 2. rlink --overwrite targeting foreign.txt fails with EPERM/EACCES and leaves foreign intact
    let mut link_overwrite = default_link_settings();
    link_overwrite.copy_settings.overwrite = true;
    let err = link::link(
        &PROGRESS,
        &root.0,
        &src.join("foreign.txt"),
        &foreign,
        &None,
        &link_overwrite,
        false,
    )
    .await
    .expect_err("rlink --overwrite over foreign file in sticky dir must fail");
    assert!(
        has_any_os_error(&err.source, &[libc::EPERM, libc::EACCES]),
        "{:#}",
        err.source
    );
    assert_eq!(std::fs::read(&foreign)?, b"owned by root");
    // 3. copy --delete pruning sticky dir hits EPERM on extraneous foreign files while pruning
    // user-owned extras and copying new files from prune_src
    let mut prune = default_copy_settings();
    prune.overwrite = true;
    prune.delete = Some(copy::DeleteSettings {
        delete_excluded: false,
    });
    let err = copy::copy(
        &PROGRESS,
        &prune_src,
        &sticky_dir,
        &prune,
        &preserve::preserve_none(),
        false,
    )
    .await
    .expect_err("copy --delete on sticky dir with extraneous foreign files must fail");
    assert!(
        has_any_os_error(&err.source, &[libc::EPERM, libc::EACCES]),
        "{:#}",
        err.source
    );
    assert!(!mine_del.exists(), "user-owned extra file must be pruned");
    assert_eq!(std::fs::read(sticky_dir.join("keep.txt"))?, b"keep");
    assert_eq!(std::fs::read(&foreign)?, b"owned by root");
    assert_eq!(std::fs::read(&foreign_extra)?, b"extra owned by root");
    // 4. rrm on sticky dir fails on foreign files while removing user-owned sibling when
    // fail_early=false
    std::fs::write(&mine_rm, b"owned by user")?;
    let err = rm::rm(&PROGRESS, &sticky_dir, &default_rm_settings())
        .await
        .expect_err("rrm on sticky dir with foreign file must fail");
    assert!(
        has_any_os_error(&err.source, &[libc::EPERM, libc::EACCES]),
        "{:#}",
        err.source
    );
    assert!(!mine_rm.exists(), "user-owned sibling must be removed");
    assert_eq!(std::fs::read(&foreign)?, b"owned by root");
    assert_eq!(std::fs::read(&foreign_extra)?, b"extra owned by root");
    // 5. rrm --fail-early fails cleanly on foreign files
    let mut rm_fail_early = default_rm_settings();
    rm_fail_early.fail_early = true;
    let err = rm::rm(&PROGRESS, &sticky_dir, &rm_fail_early)
        .await
        .expect_err("rrm --fail-early on sticky dir with foreign file must fail");
    assert!(
        has_any_os_error(&err.source, &[libc::EPERM, libc::EACCES]),
        "{:#}",
        err.source
    );
    assert_eq!(std::fs::read(&foreign)?, b"owned by root");
    Ok(())
}

#[tokio::test]
#[ignore = "requires passwordless sudo"]
async fn sudo_rchm_foreign_owned_file_reports_eperm_and_continues() -> anyhow::Result<()> {
    if !require_unprivileged_with_sudo()? {
        return Ok(());
    }
    let root = SudoCleanupDir(tempfile::tempdir()?.keep());
    let tree = root.0.join("tree");
    std::fs::create_dir_all(&tree)?;
    let foreign = tree.join("foreign.txt");
    let mine = tree.join("mine.txt");
    std::fs::write(&foreign, b"root file")?;
    std::fs::write(&mine, b"user file")?;
    std::fs::set_permissions(&foreign, std::fs::Permissions::from_mode(0o644))?;
    std::fs::set_permissions(&mine, std::fs::Permissions::from_mode(0o644))?;
    assert!(
        std::process::Command::new("sudo")
            .args(["-n", "chown", "0:0"])
            .arg(&foreign)
            .status()?
            .success()
    );
    let err = chmod::chmod(
        &PROGRESS,
        &tree,
        &file_mode_chmod_settings(0o600, false, false),
    )
    .await
    .expect_err("rchm on foreign-owned file must fail with EPERM");
    assert!(has_os_error(&err.source, libc::EPERM), "{:#}", err.source);
    assert_eq!(
        std::fs::metadata(&foreign)?.permissions().mode() & 0o777,
        0o644,
        "foreign file mode must remain unchanged"
    );
    assert_eq!(
        std::fs::metadata(&mine)?.permissions().mode() & 0o777,
        0o600,
        "user-owned sibling must still be updated when fail_early=false"
    );
    // fail_early=true must target a mode differing from foreign.txt's 0o644 so it does not no-op
    let err = chmod::chmod(
        &PROGRESS,
        &tree,
        &file_mode_chmod_settings(0o640, true, false),
    )
    .await
    .expect_err("rchm --fail-early on foreign-owned file must fail with EPERM");
    assert!(has_os_error(&err.source, libc::EPERM), "{:#}", err.source);
    Ok(())
}
