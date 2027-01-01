//! Shared in-process master + local `rcpd` subprocess harness for integration tests.
//!
//! Spawns real `rcpd` subprocesses directly inside the current mount namespace so remote copy
//! orchestration (`master_session` + real loopback TCP/TLS + stdio framing) executes against
//! namespace-private mounts or per-test FUSE mounts without relying on host `sshd`.

#![allow(dead_code, reason = "shared across integration test binaries")]

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context as _;
use common::preserve;
use futures::future::BoxFuture;
use rcp_tools_rcp::master_session::{
    ConnectionCeiling, DaemonHandle, InitialTopology, MasterRemoteRequest, MasterSessionOutcome,
    MasterSessionPlan, OpenedTunnels, RemoteBackend, RemoteConcurrencyPolicy, RemoteTransport,
    SpawnedDaemon, TunnelRequest, run_master_session,
};
use remote::protocol::{PeerIdentity, RcpdConfig, RcpdFilesInFlight, RcpdRole};
use remote::streams::{BoxedRead, BoxedWrite};
use tokio::io::AsyncReadExt as _;

const REMOTE_TEST_TIMEOUT: Duration = Duration::from_secs(30);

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
                    boot_id: Some("local-rcpd-test-boot".to_owned()),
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

/// Options for [`run_remote_copy_with_options`].
#[derive(Clone, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "test option bag mirroring independent CLI flags"
)]
pub(crate) struct RemoteCopyOptions {
    pub fail_early: bool,
    pub overwrite: bool,
    pub ignore_existing: bool,
    pub delete: bool,
    pub filter: Option<common::filter::FilterSettings>,
    pub preserve: preserve::Settings,
    pub sparse: common::copy_data::SparsePolicy,
    pub max_connections: usize,
}

impl Default for RemoteCopyOptions {
    fn default() -> Self {
        Self {
            fail_early: false,
            overwrite: false,
            ignore_existing: false,
            delete: false,
            filter: None,
            preserve: preserve::preserve_none(),
            sparse: common::copy_data::SparsePolicy::default(),
            max_connections: 4,
        }
    }
}

/// Run a full remote copy session (`master_session` + source/destination `rcpd` over loopback TLS).
pub(crate) async fn run_remote_copy(
    src: &Path,
    dst: &Path,
    fail_early: bool,
    overwrite: bool,
    preserve: preserve::Settings,
) -> anyhow::Result<MasterSessionOutcome> {
    run_remote_copy_with_options(
        src,
        dst,
        RemoteCopyOptions {
            fail_early,
            overwrite,
            preserve,
            ..Default::default()
        },
    )
    .await
}

/// Run a full remote copy session with explicit [`RemoteCopyOptions`].
pub(crate) async fn run_remote_copy_with_options(
    src: &Path,
    dst: &Path,
    options: RemoteCopyOptions,
) -> anyhow::Result<MasterSessionOutcome> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let max_connections = NonZeroUsize::new(options.max_connections).expect("nonzero");
    let pending_writes_multiplier = NonZeroUsize::new(4).expect("nonzero");
    let tcp = remote::TcpConfig {
        port_ranges: None,
        conn_timeout_sec: 10,
        network_profile: remote::NetworkProfile::Datacenter,
        buffer_size: Some(64 * 1024),
        buffer_retention_limit: Some(64 * 1024),
        keepalive_sec: 30,
        bandwidth_limit: None,
    };
    let rcpd = RcpdConfig {
        verbose: 0,
        fail_early: options.fail_early,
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
        auto_meta_histogram_interval: Duration::from_mins(1),
        no_cache: common::copy_data::NoCache::default(),
        sparse: options.sparse,
        dereference: false,
        require_toctou_safe: false,
        overwrite: options.overwrite,
        overwrite_compare: "size,mtime".to_owned(),
        overwrite_manifest_max_entries: remote::protocol::DEFAULT_OVERWRITE_MANIFEST_MAX_ENTRIES,
        overwrite_filter: None,
        ignore_existing: options.ignore_existing,
        delete: options.delete,
        delete_excluded: false,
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
        bandwidth_limit: None,
        max_connections: max_connections.get(),
        pending_writes_multiplier: pending_writes_multiplier.get(),
        chrome_trace_prefix: None,
        timings_prefix: None,
        timings_detail: false,
        flamegraph_prefix: None,
        profile_level: None,
        tokio_console: false,
        tokio_console_port: None,
        dial9: None,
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
        preserve: options.preserve,
        resolved_src_ssh: None,
        resolved_dst_ssh: None,
        request: MasterRemoteRequest {
            tcp,
            rcpd,
            filter: options.filter,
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
