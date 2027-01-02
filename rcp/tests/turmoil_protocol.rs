//! Deterministic simulated-network tests exercising the real `source` and `destination` copy
//! pipelines (`run_source_with_transport` / `run_destination_with_transport`), mTLS 1.3 / SSH
//! loopback HMAC / `Auto` handshakes, connection pools, `directory_tracker`, and teardown logic
//! over `turmoil::net` without SSH or Docker.

#[path = "support/tla_trace.rs"]
mod tla_trace;

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use futures::future::BoxFuture;
use rcp_tools_rcp::destination::run_destination_with_transport;
use rcp_tools_rcp::source::run_source_with_transport;
use remote::protocol::{
    DestinationTransport, ExtendedMetadataCapture, PeerAuth, RcpdToMaster, SourceMasterHello,
    SshAuthSecret,
};
use remote::streams::{BoxedRead, BoxedWrite, RecvStream, SendStream};
use remote::tls::generate_self_signed_cert;
use remote::transport::{BoxedTransportStream, Transport, TransportListener, TransportStream};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;
use turmoil::net::{TcpListener, TcpStream};

type EndpointResult = anyhow::Result<(String, common::copy::Summary)>;
type EndpointOutcome = Arc<Mutex<Option<EndpointResult>>>;
type HookFn = Arc<dyn Fn() + Send + Sync>;
type DataAcceptHook = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;
type ByteHookFn = Arc<dyn Fn(usize) + Send + Sync>;
type FinishHookFn = Arc<dyn Fn(&EndpointResult) + Send + Sync>;

/// How long the wall clock may run while a simulation steps through its virtual timeouts.
///
/// A bound on a hang, never on speed. Stepping through 18 s of virtual time takes about 1 s on a
/// developer's machine and has taken 15 s in a debug build on a loaded CI runner.
const WALL_CLOCK_LIMIT: Duration = Duration::from_mins(1);

fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Shared simulated link-health state used by [`TurmoilStream`] to model Linux `TCP_KEEPALIVE` and
/// `TCP_USER_TIMEOUT` faithfully.
///
/// On a healthy non-lossy link, kernel keepalive probes receive ACKs even when the application is
/// legitimately silent (for example, an idle control stream after `DiscoveryComplete` or a pooled
/// data stream between files), so [`TurmoilStream`] re-arms its timer instead of killing the
/// connection. When a test injects a partition, one-way blackhole, link hold, host crash, or
/// packet loss (`fail_rate > 0`), probes cannot complete and stalled reads/writes fail with
/// `ErrorKind::TimedOut`.
struct TurmoilLinkHealth {
    impaired: AtomicBool,
    lossy: bool,
    /// Per-socket unacked byte window applied to source writes when reverse ACKs
    /// (`destination -> source`) are blackholed. Turmoil's built-in `FlowControl` shares an
    /// in-process `Arc` directly between `WriteHalf` and `ReadHalf` without sending ACK packets
    /// over the simulated network, so a one-way `destination -> source` partition would otherwise
    /// allow unlimited source writes without stalling.
    source_unacked_write_limit: AtomicUsize,
}

impl TurmoilLinkHealth {
    fn healthy() -> Arc<Self> {
        Arc::new(Self {
            impaired: AtomicBool::new(false),
            lossy: false,
            source_unacked_write_limit: AtomicUsize::new(0),
        })
    }

    fn lossy() -> Arc<Self> {
        Arc::new(Self {
            impaired: AtomicBool::new(false),
            lossy: true,
            source_unacked_write_limit: AtomicUsize::new(0),
        })
    }

    fn set_impaired(&self, impaired: bool) {
        self.impaired.store(impaired, Ordering::Release);
    }

    fn set_source_unacked_write_limit(&self, bytes: usize) {
        self.source_unacked_write_limit
            .store(bytes, Ordering::Release);
    }

    fn source_unacked_write_limit(&self) -> usize {
        self.source_unacked_write_limit.load(Ordering::Acquire)
    }

    fn can_ack_keepalive(&self) -> bool {
        !self.lossy && !self.impaired.load(Ordering::Acquire)
    }
}

/// Simulated TCP stream with optional loopback peer-IP override (for SSH tunnel modeling),
/// virtual-time `TCP_KEEPALIVE` / `TCP_USER_TIMEOUT` modeling gated on [`TurmoilLinkHealth`], and
/// an optional byte-write observer for triggering mid-transfer faults after real payload bytes
/// are flowing.
struct TurmoilStream {
    inner: TcpStream,
    host_name: &'static str,
    peer_ip_override: Option<std::net::IpAddr>,
    read_idle_timeout: Option<Duration>,
    write_idle_timeout: Option<Duration>,
    read_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    write_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    link_health: Arc<TurmoilLinkHealth>,
    on_write_bytes: Option<ByteHookFn>,
    unacked_write_bytes: usize,
}

impl TurmoilStream {
    fn new(
        inner: TcpStream,
        host_name: &'static str,
        peer_ip_override: Option<std::net::IpAddr>,
        idle_timeout: Option<Duration>,
        link_health: Arc<TurmoilLinkHealth>,
        on_write_bytes: Option<ByteHookFn>,
    ) -> Self {
        Self {
            inner,
            host_name,
            peer_ip_override,
            read_idle_timeout: idle_timeout,
            write_idle_timeout: idle_timeout,
            read_sleep: None,
            write_sleep: None,
            link_health,
            on_write_bytes,
            unacked_write_bytes: 0,
        }
    }

    fn poll_keepalive_timer(
        sleep_slot: &mut Option<Pin<Box<tokio::time::Sleep>>>,
        timeout: Option<Duration>,
        link_health: &TurmoilLinkHealth,
        cx: &mut Context<'_>,
        label: &str,
    ) -> Option<std::io::Error> {
        let timeout = timeout?;
        let sleep = sleep_slot.get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        if sleep.as_mut().poll(cx).is_ready() {
            if link_health.can_ack_keepalive() {
                // healthy link ACKs the simulated kernel keepalive probe; re-arm and register waker
                let next = Box::pin(tokio::time::sleep(timeout));
                *sleep_slot = Some(next);
                let _ = sleep_slot.as_mut().unwrap().as_mut().poll(cx);
                return None;
            }
            *sleep_slot = None;
            return Some(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("simulated {label} timeout after {}s", timeout.as_secs()),
            ));
        }
        None
    }
}

impl AsyncRead for TurmoilStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(result) => {
                self.read_sleep = None;
                Poll::Ready(result)
            }
            Poll::Pending => {
                let this = self.get_mut();
                if let Some(err) = Self::poll_keepalive_timer(
                    &mut this.read_sleep,
                    this.read_idle_timeout,
                    &this.link_health,
                    cx,
                    "TCP keepalive",
                ) {
                    return Poll::Ready(Err(err));
                }
                Poll::Pending
            }
        }
    }
}

impl AsyncWrite for TurmoilStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let unacked_limit = if self.host_name == "source" {
            self.link_health.source_unacked_write_limit()
        } else {
            0
        };
        if unacked_limit > 0 && self.unacked_write_bytes >= unacked_limit {
            let this = self.get_mut();
            if let Some(err) = Self::poll_keepalive_timer(
                &mut this.write_sleep,
                this.write_idle_timeout,
                &this.link_health,
                cx,
                "TCP_USER_TIMEOUT",
            ) {
                return Poll::Ready(Err(err));
            }
            return Poll::Pending;
        }
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                self.write_sleep = None;
                if unacked_limit > 0 {
                    self.unacked_write_bytes = self.unacked_write_bytes.saturating_add(n);
                }
                if n > 0
                    && let Some(hook) = &self.on_write_bytes
                {
                    hook(n);
                }
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(err)) => {
                self.write_sleep = None;
                Poll::Ready(Err(err))
            }
            Poll::Pending => {
                let this = self.get_mut();
                if let Some(err) = Self::poll_keepalive_timer(
                    &mut this.write_sleep,
                    this.write_idle_timeout,
                    &this.link_health,
                    cx,
                    "TCP_USER_TIMEOUT",
                ) {
                    return Poll::Ready(Err(err));
                }
                Poll::Pending
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl TransportStream for TurmoilStream {
    fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        let mut addr = self.inner.peer_addr()?;
        if let Some(ip) = self.peer_ip_override {
            addr.set_ip(ip);
        }
        Ok(addr)
    }

    fn into_split(self: Box<Self>) -> (BoxedRead, BoxedWrite) {
        // use `tokio::io::split` rather than `turmoil::net::TcpStream::into_split`: Turmoil's
        // `OwnedWriteHalf::drop` sends FIN immediately and `OwnedReadHalf::drop` closes the
        // receiver channel so a peer's FIN triggers `Segment::Rst` on unidirectional data sockets
        // whose unused half is dropped after setup
        let (read_half, write_half) = tokio::io::split(*self);
        (Box::new(read_half), Box::new(write_half))
    }
}

struct TurmoilListener {
    inner: TcpListener,
    host_name: &'static str,
    peer_ip_override: Option<std::net::IpAddr>,
    link_health: Arc<TurmoilLinkHealth>,
    on_accept_control: Option<HookFn>,
    on_accept_data: Option<DataAcceptHook>,
    on_control_write_bytes: Option<ByteHookFn>,
    on_data_write_bytes: Option<ByteHookFn>,
}

impl TransportListener for TurmoilListener {
    fn advertised_addr(&self, _bind_ip: Option<&str>) -> anyhow::Result<std::net::SocketAddr> {
        let port = self.inner.local_addr()?.port();
        let host_ip = turmoil::lookup(self.host_name);
        Ok(std::net::SocketAddr::new(host_ip, port))
    }

    fn tunnel_target_ip(&self) -> anyhow::Result<std::net::IpAddr> {
        Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
    }

    fn accept_control<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
    ) -> BoxFuture<'a, std::io::Result<(BoxedTransportStream, std::net::SocketAddr)>> {
        Box::pin(async move {
            let (stream, addr) = self.inner.accept().await?;
            if let Some(hook) = &self.on_accept_control {
                hook();
            }
            let idle_timeout =
                (config.keepalive_sec > 0).then(|| Duration::from_secs(config.keepalive_sec));
            Ok((
                BoxedTransportStream::new(TurmoilStream::new(
                    stream,
                    self.host_name,
                    self.peer_ip_override,
                    idle_timeout,
                    Arc::clone(&self.link_health),
                    self.on_control_write_bytes.clone(),
                )),
                addr,
            ))
        })
    }

    fn accept_data(
        &self,
        _profile: remote::NetworkProfile,
        keepalive_sec: u64,
    ) -> BoxFuture<'_, std::io::Result<(BoxedTransportStream, std::net::SocketAddr)>> {
        Box::pin(async move {
            let (stream, addr) = self.inner.accept().await?;
            if let Some(hook) = &self.on_accept_data {
                hook().await;
            }
            let idle_timeout =
                (keepalive_sec > 0).then(|| Duration::from_secs(keepalive_sec.saturating_mul(2)));
            Ok((
                BoxedTransportStream::new(TurmoilStream::new(
                    stream,
                    self.host_name,
                    self.peer_ip_override,
                    idle_timeout,
                    Arc::clone(&self.link_health),
                    self.on_data_write_bytes.clone(),
                )),
                addr,
            ))
        })
    }
}

struct TurmoilTransport {
    host_name: &'static str,
    peer_ip_override: Option<std::net::IpAddr>,
    link_health: Arc<TurmoilLinkHealth>,
    on_accept_control: Option<HookFn>,
    on_accept_data: Option<DataAcceptHook>,
    on_control_write_bytes: Option<ByteHookFn>,
    on_data_write_bytes: Option<ByteHookFn>,
}

impl TurmoilTransport {
    fn direct(host_name: &'static str, link_health: Arc<TurmoilLinkHealth>) -> Arc<Self> {
        Arc::new(Self {
            host_name,
            peer_ip_override: None,
            link_health,
            on_accept_control: None,
            on_accept_data: None,
            on_control_write_bytes: None,
            on_data_write_bytes: None,
        })
    }

    fn simulated_ssh_loopback(
        host_name: &'static str,
        link_health: Arc<TurmoilLinkHealth>,
    ) -> Arc<Self> {
        Arc::new(Self {
            host_name,
            peer_ip_override: Some(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
            link_health,
            on_accept_control: None,
            on_accept_data: None,
            on_control_write_bytes: None,
            on_data_write_bytes: None,
        })
    }

    fn with_hooks(
        host_name: &'static str,
        link_health: Arc<TurmoilLinkHealth>,
        on_accept_control: Option<HookFn>,
        on_accept_data: Option<DataAcceptHook>,
        on_control_write_bytes: Option<ByteHookFn>,
        on_data_write_bytes: Option<ByteHookFn>,
    ) -> Arc<Self> {
        Arc::new(Self {
            host_name,
            peer_ip_override: None,
            link_health,
            on_accept_control,
            on_accept_data,
            on_control_write_bytes,
            on_data_write_bytes,
        })
    }
}

impl Transport for TurmoilTransport {
    fn bind_control<'a>(
        &'a self,
        _config: &'a remote::TcpConfig,
        _bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        Box::pin(async move {
            let listener = TcpListener::bind(("0.0.0.0", 0)).await?;
            let listener: Box<dyn TransportListener> = Box::new(TurmoilListener {
                inner: listener,
                host_name: self.host_name,
                peer_ip_override: self.peer_ip_override,
                link_health: Arc::clone(&self.link_health),
                on_accept_control: self.on_accept_control.clone(),
                on_accept_data: self.on_accept_data.clone(),
                on_control_write_bytes: self.on_control_write_bytes.clone(),
                on_data_write_bytes: self.on_data_write_bytes.clone(),
            });
            Ok(listener)
        })
    }

    fn bind_data<'a>(
        &'a self,
        _config: &'a remote::TcpConfig,
        _bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        Box::pin(async move {
            let listener = TcpListener::bind(("0.0.0.0", 0)).await?;
            let listener: Box<dyn TransportListener> = Box::new(TurmoilListener {
                inner: listener,
                host_name: self.host_name,
                peer_ip_override: self.peer_ip_override,
                link_health: Arc::clone(&self.link_health),
                on_accept_control: self.on_accept_control.clone(),
                on_accept_data: self.on_accept_data.clone(),
                on_control_write_bytes: self.on_control_write_bytes.clone(),
                on_data_write_bytes: self.on_data_write_bytes.clone(),
            });
            Ok(listener)
        })
    }

    fn connect_control<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        self.connect_control_with_timeout(
            addr,
            config,
            Duration::from_secs(config.conn_timeout_sec),
        )
    }

    fn connect_control_with_timeout<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        Box::pin(async move {
            let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
                .await
                .with_context(|| {
                    format!("simulated connection to {addr} timed out after {timeout:?}")
                })?
                .with_context(|| format!("failed to connect to {addr}"))?;
            let idle_timeout =
                (config.keepalive_sec > 0).then(|| Duration::from_secs(config.keepalive_sec));
            Ok(BoxedTransportStream::new(TurmoilStream::new(
                stream,
                self.host_name,
                self.peer_ip_override,
                idle_timeout,
                Arc::clone(&self.link_health),
                None,
            )))
        })
    }

    fn connect_data(
        &self,
        addr: std::net::SocketAddr,
        _profile: remote::NetworkProfile,
        keepalive_sec: u64,
    ) -> BoxFuture<'_, std::io::Result<BoxedTransportStream>> {
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            let idle_timeout =
                (keepalive_sec > 0).then(|| Duration::from_secs(keepalive_sec.saturating_mul(2)));
            Ok(BoxedTransportStream::new(TurmoilStream::new(
                stream,
                self.host_name,
                self.peer_ip_override,
                idle_timeout,
                Arc::clone(&self.link_health),
                None,
            )))
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum SecurityMode {
    Plaintext,
    Tls,
    AutoDirectTls,
    SshLoopbackHmac,
    AutoSshLoopbackHmac,
    /// Deliberately pairs `SshSharedSecret` with non-loopback Turmoil IPs to verify fail-closed.
    SshNonLoopbackRejected,
    /// Deliberately pairs `AutoTlsOrSshSecret` with `MasterSshTunnel` over non-loopback IPs.
    AutoSshNonLoopbackRejected,
}

#[derive(Default)]
struct EndpointHooks {
    source_peer_connected: Option<Arc<AtomicBool>>,
    on_source_finish: Option<FinishHookFn>,
    on_destination_finish: Option<FinishHookFn>,
    fd_budget: Option<u64>,
    manifest_cap: Option<usize>,
    max_files_in_flight: Option<usize>,
}

struct SimCopyOutcome {
    source_result: EndpointResult,
    destination_result: EndpointResult,
    source_progress: Arc<common::progress::Progress>,
    destination_progress: Arc<common::progress::Progress>,
    source_peer_connected: bool,
    destination_peer_connected: bool,
}

fn default_copy_settings() -> common::copy::Settings {
    common::copy::Settings {
        reflink: common::copy_data::ReflinkMode::Auto,
        sparse: common::copy_data::SparsePolicy::default(),
        local_copy_handoff: common::copy::LocalCopyHandoff::default(),
        cache_hints: common::copy_data::CacheHints::default(),
        local_copy_buffer_retention_limit: common::copy_data::BufferRetentionLimit::default(),
        dereference: false,
        fail_early: false,
        overwrite: false,
        overwrite_compare: common::filecmp::MetadataCmpSettings {
            size: true,
            mtime: true,
            ..Default::default()
        },
        overwrite_filter: None,
        ignore_existing: false,
        chunk_size: 0,
        skip_specials: false,
        remote_copy_buffer_size: 8 * 1024,
        filter: None,
        dry_run: None,
        delete: None,
    }
}

fn default_tcp_config(conn_timeout_sec: u64, keepalive_sec: u64) -> remote::TcpConfig {
    remote::TcpConfig {
        port_ranges: None,
        conn_timeout_sec,
        network_profile: remote::NetworkProfile::Internet,
        buffer_size: Some(16 * 1024),
        buffer_retention_limit: None,
        keepalive_sec,
        bandwidth_limit: None,
    }
}

fn remote_concurrency_with_budget(
    max_connections: usize,
    fd_budget: Option<u64>,
    max_files_override: Option<usize>,
) -> (remote::ResolvedRemoteConcurrency, common::EndpointAdmission) {
    let conns = NonZeroUsize::new(max_connections.max(1)).unwrap();
    let max_files = if let Some(override_files) = max_files_override {
        NonZeroUsize::new(override_files.max(1)).unwrap()
    } else if fd_budget.is_some() {
        NonZeroUsize::MIN
    } else {
        NonZeroUsize::new(16).unwrap()
    };
    let budget = fd_budget.unwrap_or(1024);
    let concurrency = remote::resolve_remote_concurrency(
        common::ConcurrencyLimit::Limited(conns),
        conns,
        max_files,
    )
    .unwrap();
    let admission = common::EndpointAdmission::Remote(
        common::RemoteResources::for_limits(
            Some(std::num::NonZeroU64::new(budget).unwrap()),
            conns,
            conns,
            max_files,
            0,
        )
        .unwrap(),
    );
    (concurrency, admission)
}

fn remote_concurrency(
    max_connections: usize,
) -> (remote::ResolvedRemoteConcurrency, common::EndpointAdmission) {
    remote_concurrency_with_budget(max_connections, None, None)
}

#[derive(Debug, PartialEq, Eq)]
enum TreeEntry {
    Dir,
    File(Vec<u8>),
    Symlink(PathBuf),
}

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, TreeEntry> {
    fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<PathBuf, TreeEntry>) {
        let mut entries: Vec<_> = std::fs::read_dir(cur)
            .unwrap()
            .map(|e| e.unwrap())
            .collect();
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for entry in entries {
            let path = entry.path();
            let rel = path.strip_prefix(base).unwrap().to_path_buf();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let ft = meta.file_type();
            if ft.is_dir() {
                out.insert(rel, TreeEntry::Dir);
                walk(base, &path, out);
            } else if ft.is_symlink() {
                let target = std::fs::read_link(&path).unwrap();
                out.insert(rel, TreeEntry::Symlink(target));
            } else if ft.is_file() {
                let bytes = std::fs::read(&path).unwrap();
                out.insert(rel, TreeEntry::File(bytes));
            }
        }
    }
    let mut out = BTreeMap::new();
    if root.exists() {
        walk(root, root, &mut out);
    }
    out
}

fn populate_sample_tree(root: &Path, file_count: usize, file_size: usize) {
    std::fs::create_dir_all(root.join("alpha/nested")).unwrap();
    std::fs::create_dir_all(root.join("beta/empty_dir")).unwrap();
    for i in 0..file_count {
        let dir = match i % 3 {
            0 => root.join("alpha"),
            1 => root.join("alpha/nested"),
            _ => root.join("beta"),
        };
        let mut content = vec![0u8; file_size];
        for (idx, byte) in content.iter_mut().enumerate() {
            *byte = u8::try_from((i * 31 + idx * 17 + 7) & 0xff).unwrap();
        }
        std::fs::write(dir.join(format!("file_{i:02}.bin")), content).unwrap();
    }
    std::os::unix::fs::symlink("file_00.bin", root.join("alpha/link_to_first")).unwrap();
}

#[expect(
    clippy::too_many_arguments,
    reason = "test harness accepts all simulation parameters directly instead of introducing a one-off options struct"
)]
#[expect(
    clippy::too_many_lines,
    reason = "core Turmoil pair simulation harness wiring security mode, source client, and destination client"
)]
fn run_simulated_pair(
    mut sim: turmoil::Sim<'_>,
    src_path: PathBuf,
    dst_path: PathBuf,
    settings: common::copy::Settings,
    preserve: common::preserve::Settings,
    tcp_config: remote::TcpConfig,
    max_connections: usize,
    security: SecurityMode,
    src_transport: Arc<dyn Transport>,
    dst_transport: Arc<dyn Transport>,
    hooks: EndpointHooks,
) -> turmoil::Result<SimCopyOutcome> {
    install_crypto_provider();
    let (src_cert, dst_cert, src_auth, dst_auth, dst_mode) = match security {
        SecurityMode::Plaintext => (
            None,
            None,
            PeerAuth::None,
            PeerAuth::None,
            DestinationTransport::Direct,
        ),
        SecurityMode::Tls => {
            let sc = Arc::new(generate_self_signed_cert().unwrap());
            let dc = Arc::new(generate_self_signed_cert().unwrap());
            let sa = PeerAuth::Tls {
                peer_fingerprint: dc.fingerprint,
            };
            let da = PeerAuth::Tls {
                peer_fingerprint: sc.fingerprint,
            };
            (Some(sc), Some(dc), sa, da, DestinationTransport::Direct)
        }
        SecurityMode::AutoDirectTls => {
            let sc = Arc::new(generate_self_signed_cert().unwrap());
            let dc = Arc::new(generate_self_signed_cert().unwrap());
            let secret = SshAuthSecret::generate();
            let sa = PeerAuth::AutoTlsOrSshSecret {
                peer_fingerprint: dc.fingerprint,
                secret: secret.clone(),
            };
            let da = PeerAuth::AutoTlsOrSshSecret {
                peer_fingerprint: sc.fingerprint,
                secret,
            };
            (Some(sc), Some(dc), sa, da, DestinationTransport::Direct)
        }
        SecurityMode::SshLoopbackHmac | SecurityMode::SshNonLoopbackRejected => {
            let secret = SshAuthSecret::generate();
            (
                None,
                None,
                PeerAuth::SshSharedSecret {
                    secret: secret.clone(),
                },
                PeerAuth::SshSharedSecret { secret },
                DestinationTransport::MasterSshTunnel,
            )
        }
        SecurityMode::AutoSshLoopbackHmac | SecurityMode::AutoSshNonLoopbackRejected => {
            let sc = Arc::new(generate_self_signed_cert().unwrap());
            let dc = Arc::new(generate_self_signed_cert().unwrap());
            let secret = SshAuthSecret::generate();
            let sa = PeerAuth::AutoTlsOrSshSecret {
                peer_fingerprint: dc.fingerprint,
                secret: secret.clone(),
            };
            let da = PeerAuth::AutoTlsOrSshSecret {
                peer_fingerprint: sc.fingerprint,
                secret,
            };
            (
                Some(sc),
                Some(dc),
                sa,
                da,
                DestinationTransport::MasterSshTunnel,
            )
        }
    };
    let (hello_tx, hello_rx) = oneshot::channel::<SourceMasterHello>();
    let source_out: EndpointOutcome = Arc::new(Mutex::new(None));
    let dest_out: EndpointOutcome = Arc::new(Mutex::new(None));
    let source_progress = Arc::new(common::progress::Progress::new());
    let destination_progress = Arc::new(common::progress::Progress::new());
    let src_peer_connected = hooks
        .source_peer_connected
        .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
    let dst_peer_connected = Arc::new(AtomicBool::new(false));
    let (src_concurrency, src_admission) =
        remote_concurrency_with_budget(max_connections, hooks.fd_budget, hooks.max_files_in_flight);
    let (dst_concurrency, dst_admission) =
        remote_concurrency_with_budget(max_connections, hooks.fd_budget, hooks.max_files_in_flight);
    let src_settings = settings.clone();
    let src_tcp = tcp_config.clone();
    let source_out_c = Arc::clone(&source_out);
    let source_progress_c = Arc::clone(&source_progress);
    let src_peer_connected_c = Arc::clone(&src_peer_connected);
    let on_source_finish = hooks.on_source_finish;
    sim.client("source", async move {
        let (master_tx, master_rx) = remote::stdio::daemon_control_channel();
        let (_trace_tx, trace_rx) = tokio::sync::mpsc::unbounded_channel();
        let (writer_end, reader_end) = tokio::io::duplex(8 * 1024);
        let writer_shutdown = CancellationToken::new();
        let writer_task = tokio::spawn(remote::stdio::run_daemon_stdout_writer(
            master_rx,
            trace_rx,
            SendStream::new(writer_end),
            writer_shutdown.clone(),
        ));
        let hello_task = tokio::spawn(async move {
            let mut recv = RecvStream::new(reader_end);
            if let Ok(Some(RcpdToMaster::SourceHello(hello))) =
                recv.recv_object::<RcpdToMaster>().await
            {
                let _ = hello_tx.send(hello);
            }
            while let Ok(Some(_)) = recv.recv_object::<RcpdToMaster>().await {}
        });
        let res = Box::pin(common::task_scope::scope_progress(
            source_progress_c,
            common::task_scope::scope_tasks(run_source_with_transport(
                &master_tx,
                &src_path,
                &dst_path,
                &src_settings,
                ExtendedMetadataCapture::default(),
                &src_tcp,
                src_concurrency,
                src_admission,
                common::FilesInFlightSource::Explicit,
                None,
                Duration::from_secs(src_tcp.conn_timeout_sec),
                src_cert.as_deref(),
                &src_auth,
                src_peer_connected_c.as_ref(),
                src_transport,
            )),
        ))
        .await;
        if let Some(hook) = &on_source_finish {
            hook(&res);
        }
        writer_shutdown.cancel();
        drop(master_tx);
        let _ = writer_task.await;
        let _ = hello_task.await;
        *source_out_c.lock().unwrap() = Some(res);
        Ok(())
    });
    let dest_out_c = Arc::clone(&dest_out);
    let destination_progress_c = Arc::clone(&destination_progress);
    let dst_peer_connected_c = Arc::clone(&dst_peer_connected);
    let on_destination_finish = hooks.on_destination_finish;
    let manifest_cap = hooks.manifest_cap.unwrap_or(10_000);
    sim.client("destination", async move {
        let hello = hello_rx
            .await
            .expect("source must emit SourceMasterHello before destination connects");
        let (master_tx, _master_rx) = remote::stdio::daemon_control_channel();
        let cleanup = remote::RemoteCleanup::new()?;
        let res = Box::pin(common::task_scope::scope_progress(
            destination_progress_c,
            common::task_scope::scope_tasks(run_destination_with_transport(
                &hello.control_addr,
                &[hello.data_addr],
                &hello.server_name,
                &settings,
                manifest_cap,
                &preserve,
                &tcp_config,
                dst_concurrency,
                dst_admission,
                dst_cert.as_deref(),
                &dst_auth,
                &dst_mode,
                &master_tx,
                None,
                &cleanup,
                &dst_peer_connected_c,
                dst_transport,
            )),
        ))
        .await;
        if let Some(hook) = &on_destination_finish {
            hook(&res);
        }
        cleanup.finish();
        *dest_out_c.lock().unwrap() = Some(res);
        Ok(())
    });
    sim.run()?;
    let source_result = source_out
        .lock()
        .unwrap()
        .take()
        .expect("source client must record its outcome");
    let destination_result = dest_out
        .lock()
        .unwrap()
        .take()
        .expect("destination client must record its outcome");
    Ok(SimCopyOutcome {
        source_result,
        destination_result,
        source_progress,
        destination_progress,
        source_peer_connected: src_peer_connected.load(Ordering::Acquire),
        destination_peer_connected: dst_peer_connected.load(Ordering::Acquire),
    })
}

#[test]
fn simulated_mtls_full_tree_copy_preserves_contents_and_isolates_summaries() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 9, 12 * 1024);
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(101)
        .build();
    let health = TurmoilLinkHealth::healthy();
    let outcome = run_simulated_pair(
        sim,
        src.clone(),
        dst.clone(),
        default_copy_settings(),
        common::preserve::preserve_none(),
        default_tcp_config(10, 5),
        4,
        SecurityMode::Tls,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    let (_, src_summary) = outcome
        .source_result
        .expect("mTLS simulated source must succeed");
    let (_, dst_summary) = outcome
        .destination_result
        .expect("mTLS simulated destination must succeed");
    assert_eq!(snapshot_tree(&src), snapshot_tree(&dst));
    // verify per-endpoint progress scoping prevented source/destination double counting
    assert_eq!(dst_summary.files_copied, 9);
    assert_eq!(dst_summary.bytes_copied, 9 * 12 * 1024);
    assert_eq!(dst_summary.symlinks_created, 1);
    assert_eq!(dst_summary.directories_created, 5);
    assert_eq!(src_summary.files_skipped, 0);
    assert_eq!(outcome.source_progress.files_copied.get(), 9);
    assert_eq!(outcome.destination_progress.files_copied.get(), 9);
    Ok(())
}

#[test]
fn simulated_ssh_hmac_and_auto_modes_enforce_loopback_and_transfer_tree() -> turmoil::Result {
    for (seed, mode, loopback, expect_ok) in [
        (201, SecurityMode::AutoDirectTls, false, true),
        (202, SecurityMode::SshLoopbackHmac, true, true),
        (203, SecurityMode::AutoSshLoopbackHmac, true, true),
        (204, SecurityMode::SshNonLoopbackRejected, false, false),
        (205, SecurityMode::AutoSshNonLoopbackRejected, false, false),
    ] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 4, 4096);
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(seed)
            .build();
        let health = TurmoilLinkHealth::healthy();
        let src_transport: Arc<dyn Transport> = if loopback {
            TurmoilTransport::simulated_ssh_loopback("source", Arc::clone(&health))
        } else {
            TurmoilTransport::direct("source", Arc::clone(&health))
        };
        let dst_transport: Arc<dyn Transport> = if loopback {
            TurmoilTransport::simulated_ssh_loopback("destination", health)
        } else {
            TurmoilTransport::direct("destination", health)
        };
        let outcome = run_simulated_pair(
            sim,
            src.clone(),
            dst.clone(),
            default_copy_settings(),
            common::preserve::preserve_none(),
            default_tcp_config(10, 5),
            2,
            mode,
            src_transport,
            dst_transport,
            EndpointHooks::default(),
        )?;
        if expect_ok {
            outcome
                .source_result
                .unwrap_or_else(|e| panic!("source failed for {mode:?}: {e:#}"));
            let (_, dst_summary) = outcome
                .destination_result
                .unwrap_or_else(|e| panic!("destination failed for {mode:?}: {e:#}"));
            assert_eq!(snapshot_tree(&src), snapshot_tree(&dst), "mode {mode:?}");
            assert_eq!(dst_summary.files_copied, 4, "mode {mode:?}");
        } else {
            let src_err = outcome
                .source_result
                .expect_err("non-loopback SSH HMAC must fail on source");
            let dst_err = outcome
                .destination_result
                .expect_err("non-loopback SSH HMAC must fail on destination");
            assert!(
                format!("{dst_err:#}").contains("non-loopback peer"),
                "expected destination non-loopback rejection for {mode:?}, got dst={dst_err:#}"
            );
            match mode {
                SecurityMode::SshNonLoopbackRejected => {
                    assert!(
                        format!("{src_err:#}").contains("non-loopback peer"),
                        "expected source non-loopback rejection, got src={src_err:#}"
                    );
                }
                SecurityMode::AutoSshNonLoopbackRejected => {
                    assert!(
                        format!("{src_err:#}").contains("non-loopback peer")
                            || format!("{src_err:#}").contains("before starting handshake"),
                        "expected source fail-closed error in Auto mode, got src={src_err:#}"
                    );
                }
                _ => unreachable!(),
            }
        }
    }
    Ok(())
}

#[test]
fn simulated_mid_transfer_partition_tears_down_cleanly_without_hang() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 12, 32 * 1024);
    let health = TurmoilLinkHealth::healthy();
    let health_hook = Arc::clone(&health);
    let data_bytes_written = Arc::new(AtomicUsize::new(0));
    let data_bytes_hook = Arc::clone(&data_bytes_written);
    let partitioned = Arc::new(AtomicBool::new(false));
    let partitioned_hook = Arc::clone(&partitioned);
    // wait until >48 KiB of encrypted data traffic has left source (past the ~3 KiB mTLS
    // handshakes and squarely into file payloads) before severing the link
    let on_data_write: ByteHookFn = Arc::new(move |n| {
        let total = data_bytes_hook.fetch_add(n, Ordering::AcqRel) + n;
        if total >= 48 * 1024 && !partitioned_hook.swap(true, Ordering::AcqRel) {
            health_hook.set_impaired(true);
            turmoil::partition("source", "destination");
        }
    });
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(5))
        .max_message_latency(Duration::from_millis(15))
        .rng_seed(301)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        default_copy_settings(),
        common::preserve::preserve_none(),
        default_tcp_config(5, 3),
        2,
        SecurityMode::Tls,
        TurmoilTransport::with_hooks(
            "source",
            Arc::clone(&health),
            None,
            None,
            None,
            Some(on_data_write),
        ),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(partitioned.load(Ordering::Acquire));
    assert!(
        data_bytes_written.load(Ordering::Acquire) >= 48 * 1024,
        "partition must fire mid-transfer after payload bytes were sent"
    );
    assert!(
        outcome.destination_progress.files_copied.get() < 12,
        "partition must cut off the transfer before all 12 files complete"
    );
    assert!(
        outcome.source_result.is_err(),
        "source must fail on mid-transfer partition, got: {:?}",
        outcome.source_result
    );
    assert!(
        outcome.destination_result.is_err(),
        "destination must fail on mid-transfer partition, got: {:?}",
        outcome.destination_result
    );
    Ok(())
}

#[test]
fn simulated_asymmetric_oneway_blackhole_tears_down_both_directions() -> turmoil::Result {
    for (seed, blackhole_src_to_dst) in [(401, true), (402, false)] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        // 24 × 64 KiB (1.5 MiB) exceeds the simulated per-socket unacked TCP send window across
        // both concurrent data connections so blackholing destination -> source ACKs stalls source
        // writes mid-transfer even while source -> destination remains open
        populate_sample_tree(&src, 24, 64 * 1024);
        let health = TurmoilLinkHealth::healthy();
        let health_hook = Arc::clone(&health);
        let data_bytes_written = Arc::new(AtomicUsize::new(0));
        let data_bytes_hook = Arc::clone(&data_bytes_written);
        let triggered = Arc::new(AtomicBool::new(false));
        let triggered_hook = Arc::clone(&triggered);
        let on_data_write: ByteHookFn = Arc::new(move |n| {
            let total = data_bytes_hook.fetch_add(n, Ordering::AcqRel) + n;
            if total >= 48 * 1024 && !triggered_hook.swap(true, Ordering::AcqRel) {
                health_hook.set_impaired(true);
                if blackhole_src_to_dst {
                    turmoil::partition_oneway("source", "destination");
                } else {
                    turmoil::partition_oneway("destination", "source");
                    health_hook.set_source_unacked_write_limit(256 * 1024);
                }
            }
        });
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .min_message_latency(Duration::from_millis(5))
            .max_message_latency(Duration::from_millis(10))
            .rng_seed(seed)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src.clone(),
            dst.clone(),
            default_copy_settings(),
            common::preserve::preserve_none(),
            default_tcp_config(5, 3),
            2,
            SecurityMode::Tls,
            TurmoilTransport::with_hooks(
                "source",
                Arc::clone(&health),
                None,
                None,
                None,
                Some(on_data_write),
            ),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(triggered.load(Ordering::Acquire));
        assert!(
            data_bytes_written.load(Ordering::Acquire) >= 48 * 1024,
            "blackhole must fire after payload bytes were sent"
        );
        assert!(
            outcome.destination_progress.files_copied.get() < 24,
            "blackhole (src->dst={blackhole_src_to_dst}) must cut off transfer before all 24 files complete"
        );
        assert!(
            outcome.source_result.is_err() && outcome.destination_result.is_err(),
            "asymmetric blackhole (src->dst={blackhole_src_to_dst}) must fail both endpoints: src={:?} dst={:?}",
            outcome.source_result,
            outcome.destination_result
        );
    }
    Ok(())
}

fn verify_stalled_control_handshake_timeout() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 3, 2048);
    let health = TurmoilLinkHealth::healthy();
    let health_hook = Arc::clone(&health);
    let on_ctrl_accept: HookFn = Arc::new(move || {
        health_hook.set_impaired(true);
        turmoil::hold("destination", "source");
    });
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(501)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        default_copy_settings(),
        common::preserve::preserve_none(),
        // disable simulated keepalive so the 10s accept_control_bounded handshake timeout itself fires
        default_tcp_config(10, 0),
        2,
        SecurityMode::Tls,
        TurmoilTransport::with_hooks(
            "source",
            Arc::clone(&health),
            Some(on_ctrl_accept),
            None,
            None,
            None,
        ),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    let src_err = outcome
        .source_result
        .expect_err("stalled control TLS handshake must fail source");
    let dst_err = outcome
        .destination_result
        .expect_err("stalled control TLS handshake must fail destination");
    assert!(
        format!("{src_err:#}").contains("TLS handshake timed out for control connection"),
        "expected source control handshake timeout: {src_err:#}"
    );
    assert!(
        format!("{dst_err:#}").contains("TLS handshake timed out for control connection")
            || format!("{dst_err:#}").contains("TLS handshake"),
        "expected destination control handshake error: {dst_err:#}"
    );
    Ok(())
}

fn verify_stalled_data_handshake_timeout() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 3, 2048);
    let health = TurmoilLinkHealth::healthy();
    let health_hook = Arc::clone(&health);
    let held = Arc::new(AtomicBool::new(false));
    let held_hook = Arc::clone(&held);
    let on_data_accept: DataAcceptHook = Arc::new(move || {
        if !held_hook.swap(true, Ordering::AcqRel) {
            health_hook.set_impaired(true);
            turmoil::hold("destination", "source");
        }
        Box::pin(std::future::ready(()))
    });
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(502)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        default_copy_settings(),
        common::preserve::preserve_none(),
        // keepalive (20s) > conn_timeout (8s) so destination's DataConnectionPool timeout fires first
        default_tcp_config(8, 20),
        1,
        SecurityMode::Tls,
        TurmoilTransport::with_hooks(
            "source",
            Arc::clone(&health),
            None,
            Some(on_data_accept),
            None,
            None,
        ),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(held.load(Ordering::Acquire));
    let src_err = outcome
        .source_result
        .expect_err("stalled data handshake must fail source");
    let dst_err = outcome
        .destination_result
        .expect_err("stalled data handshake must fail destination");
    assert!(
        format!("{dst_err:#}").contains("timed out"),
        "expected destination data handshake timeout: {dst_err:#}"
    );
    let _ = src_err;
    Ok(())
}

#[test]
fn simulated_stalled_control_and_data_handshakes_time_out_in_virtual_time() -> turmoil::Result {
    let wall_start = Instant::now();
    // 1. stall control handshake immediately after TCP accept -> 10s conn_timeout fires in virtual time
    verify_stalled_control_handshake_timeout()?;
    // 2. allow control handshake, stall all data handshakes -> bounded 8s DataConnectionPool timeout
    verify_stalled_data_handshake_timeout()?;
    assert!(
        wall_start.elapsed() < WALL_CLOCK_LIMIT,
        "the simulated handshake timeouts took {:?} of wall time",
        wall_start.elapsed()
    );
    Ok(())
}

#[test]
fn simulated_transient_link_hold_pauses_and_recovers_byte_identically() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 10, 24 * 1024);
    let health = TurmoilLinkHealth::healthy();
    let health_hook = Arc::clone(&health);
    let health_chaos = Arc::clone(&health);
    let data_bytes_written = Arc::new(AtomicUsize::new(0));
    let data_bytes_hook = Arc::clone(&data_bytes_written);
    let data_started = Arc::new(Notify::new());
    let data_started_hook = Arc::clone(&data_started);
    let held_once = Arc::new(AtomicBool::new(false));
    let held_once_hook = Arc::clone(&held_once);
    // hold the link after >48 KiB of data payload is already in flight through mTLS
    let on_data_write: ByteHookFn = Arc::new(move |n| {
        let total = data_bytes_hook.fetch_add(n, Ordering::AcqRel) + n;
        if total >= 48 * 1024 && !held_once_hook.swap(true, Ordering::AcqRel) {
            health_hook.set_impaired(true);
            turmoil::hold("source", "destination");
            data_started_hook.notify_one();
        }
    });
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(2))
        .max_message_latency(Duration::from_millis(8))
        .rng_seed(601)
        .build();
    // separate chaos controller releases the link after 250ms virtual hold (< 10s keepalive)
    sim.client("chaos", async move {
        data_started.notified().await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        health_chaos.set_impaired(false);
        turmoil::release("source", "destination");
        Ok(())
    });
    let outcome = run_simulated_pair(
        sim,
        src.clone(),
        dst.clone(),
        default_copy_settings(),
        common::preserve::preserve_none(),
        default_tcp_config(15, 10),
        3,
        SecurityMode::Tls,
        TurmoilTransport::with_hooks(
            "source",
            Arc::clone(&health),
            None,
            None,
            None,
            Some(on_data_write),
        ),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(held_once.load(Ordering::Acquire));
    assert!(data_bytes_written.load(Ordering::Acquire) >= 48 * 1024);
    outcome
        .source_result
        .expect("source must recover after transient hold");
    let (_, dst_summary) = outcome
        .destination_result
        .expect("destination must recover after transient hold");
    assert_eq!(snapshot_tree(&src), snapshot_tree(&dst));
    assert_eq!(dst_summary.files_copied, 10);
    Ok(())
}

#[test]
fn simulated_overwrite_manifest_skips_unchanged_and_updates_changed_under_latency()
-> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(src.join("sub")).unwrap();
    std::fs::create_dir_all(dst.join("sub")).unwrap();
    // unchanged file: identical size and mtime
    let fixed_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    std::fs::write(src.join("sub/same.txt"), b"identical bytes").unwrap();
    std::fs::write(dst.join("sub/same.txt"), b"identical bytes").unwrap();
    filetime::set_file_mtime(src.join("sub/same.txt"), fixed_mtime).unwrap();
    filetime::set_file_mtime(dst.join("sub/same.txt"), fixed_mtime).unwrap();
    // changed file: different size and content (27 bytes replacing 3 bytes)
    std::fs::write(src.join("sub/changed.txt"), b"new updated content payload").unwrap();
    std::fs::write(dst.join("sub/changed.txt"), b"old").unwrap();
    // new file: missing on destination (14 bytes)
    std::fs::write(src.join("sub/fresh.txt"), b"brand new file").unwrap();
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(15))
        .max_message_latency(Duration::from_millis(40))
        .rng_seed(701)
        .build();
    let health = TurmoilLinkHealth::healthy();
    let outcome = run_simulated_pair(
        sim,
        src.clone(),
        dst.clone(),
        settings,
        common::preserve::preserve_all(),
        default_tcp_config(15, 10),
        2,
        SecurityMode::AutoDirectTls,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    outcome
        .source_result
        .expect("overwrite manifest source must succeed");
    let (_, dst_summary) = outcome
        .destination_result
        .expect("overwrite manifest destination must succeed");
    assert_eq!(snapshot_tree(&src), snapshot_tree(&dst));
    // verify overwrite manifest skipped `sub/same.txt` on the source side (only 2 files / 41 bytes sent)
    assert_eq!(outcome.source_progress.files_copied.get(), 2);
    assert_eq!(outcome.source_progress.bytes_copied.get(), 27 + 14);
    assert_eq!(dst_summary.files_unchanged, 1);
    assert_eq!(dst_summary.files_copied, 2);
    assert_eq!(dst_summary.rm_summary.files_removed, 1);
    assert_eq!(dst_summary.rm_summary.bytes_removed, 3);
    // verify remove_existing_dst updated the scoped destination counters without touching globals
    assert_eq!(common::get_progress().files_removed.get(), 0);
    assert_eq!(common::get_progress().bytes_removed.get(), 0);
    Ok(())
}

#[test]
fn simulated_unreadable_source_file_best_effort_vs_fail_early() -> turmoil::Result {
    // SAFETY: `geteuid` is an always-safe POSIX syscall taking no pointers.
    if unsafe { libc::geteuid() } == 0 {
        return Ok(());
    }
    for fail_early in [false, true] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("dir")).unwrap();
        std::fs::write(src.join("dir/ok_a.txt"), b"alpha").unwrap();
        std::fs::write(src.join("dir/ok_b.txt"), b"beta").unwrap();
        let blocked = src.join("dir/unreadable.txt");
        std::fs::write(&blocked, b"secret").unwrap();
        std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let mut settings = default_copy_settings();
        settings.fail_early = fail_early;
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(if fail_early { 802 } else { 801 })
            .build();
        let health = TurmoilLinkHealth::healthy();
        let outcome = run_simulated_pair(
            sim,
            src.clone(),
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 5),
            2,
            SecurityMode::Tls,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        // restore permissions so TempDir cleanup always succeeds cleanly
        let _ = std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o644));
        let src_err = outcome
            .source_result
            .expect_err("unreadable source file must report error");
        let src_err_text = format!("{src_err:#}");
        assert!(
            src_err_text.contains("Permission denied") || src_err_text.contains("unreadable.txt"),
            "expected permission error for unreadable.txt (fail_early={fail_early}), got: {src_err_text}"
        );
        if fail_early {
            assert!(
                outcome.destination_result.is_err(),
                "fail-early must abort destination instead of completing cleanly"
            );
        } else {
            let (_, dst_summary) = outcome
                .destination_result
                .expect("best-effort destination must complete remaining files cleanly");
            assert_eq!(dst_summary.files_copied, 2);
            assert_eq!(std::fs::read(dst.join("dir/ok_a.txt")).unwrap(), b"alpha");
            assert_eq!(std::fs::read(dst.join("dir/ok_b.txt")).unwrap(), b"beta");
            assert!(!dst.join("dir/unreadable.txt").exists());
        }
    }
    Ok(())
}

#[test]
fn simulated_dry_run_completes_and_aborts_cleanly_on_partition() -> turmoil::Result {
    // 1. clean dry-run preview reports accurate counts and leaves destination untouched
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 5, 1024);
        let mut settings = default_copy_settings();
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(901)
            .build();
        let health = TurmoilLinkHealth::healthy();
        let outcome = run_simulated_pair(
            sim,
            src,
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 5),
            2,
            SecurityMode::Tls,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        let (_, src_summary) = outcome.source_result.expect("dry-run source must succeed");
        outcome
            .destination_result
            .expect("dry-run destination must succeed");
        assert_eq!(src_summary.files_copied, 5);
        assert_eq!(src_summary.bytes_copied, 5 * 1024);
        assert_eq!(src_summary.directories_created, 5);
        assert_eq!(src_summary.symlinks_created, 1);
        assert!(!dst.exists(), "dry-run must not create destination");
    }
    // 2. partition after control mTLS handshake succeeds (during active dry-run session) aborts
    //    cleanly without hanging
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 5, 1024);
        let mut settings = default_copy_settings();
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        let health = TurmoilLinkHealth::healthy();
        let health_hook = Arc::clone(&health);
        let src_peer_connected = Arc::new(AtomicBool::new(false));
        let src_peer_connected_hook = Arc::clone(&src_peer_connected);
        let partitioned = Arc::new(AtomicBool::new(false));
        let partitioned_hook = Arc::clone(&partitioned);
        // partition only once `source` has completed control mTLS (`peer_connected == true`) and
        // starts writing dry-run control frames (`DryRunReady` / `DiscoveryComplete`)
        let on_ctrl_write: ByteHookFn = Arc::new(move |_| {
            if src_peer_connected_hook.load(Ordering::Acquire)
                && !partitioned_hook.swap(true, Ordering::AcqRel)
            {
                health_hook.set_impaired(true);
                turmoil::partition("source", "destination");
            }
        });
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .min_message_latency(Duration::from_millis(5))
            .max_message_latency(Duration::from_millis(10))
            .rng_seed(902)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src,
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(5, 3),
            2,
            SecurityMode::Tls,
            TurmoilTransport::with_hooks(
                "source",
                Arc::clone(&health),
                None,
                None,
                Some(on_ctrl_write),
                None,
            ),
            TurmoilTransport::direct("destination", health),
            EndpointHooks {
                source_peer_connected: Some(src_peer_connected),
                ..EndpointHooks::default()
            },
        )?;
        assert!(partitioned.load(Ordering::Acquire));
        assert!(
            outcome.source_peer_connected && outcome.destination_peer_connected,
            "partition must happen after control mTLS handshake succeeded on both endpoints"
        );
        assert!(outcome.source_result.is_err() && outcome.destination_result.is_err());
        assert!(!dst.exists());
    }
    Ok(())
}

/// Wrapper stream that injects a deterministic mid-body data truncation on the destination's first
/// data connection once `remaining_before_eof` bytes have been read, recording protocol events for
/// the 5-event full-pipeline teardown subset (`DataPrefix`, `ShortData`, `ControlEOF`,
/// `DestinationError`, `SourceError`).
struct TruncatingDataRead {
    inner: BoxedRead,
    remaining_before_eof: usize,
    truncated: bool,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

impl AsyncRead for TruncatingDataRead {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.truncated {
            return Poll::Ready(Ok(()));
        }
        if self.remaining_before_eof == 0 {
            self.truncated = true;
            self.trace.lock().unwrap().push("ShortData");
            return Poll::Ready(Ok(()));
        }
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let max_to_read = buf.remaining().min(self.remaining_before_eof);
        let mut limited_storage = vec![0u8; max_to_read];
        let mut limited_buf = ReadBuf::new(&mut limited_storage);
        match Pin::new(&mut self.inner).poll_read(cx, &mut limited_buf) {
            Poll::Ready(Ok(())) => {
                let n = limited_buf.filled().len();
                if n > 0 {
                    buf.put_slice(limited_buf.filled());
                    self.remaining_before_eof -= n;
                    if self.remaining_before_eof == 0 {
                        self.trace.lock().unwrap().push("DataPrefix");
                    }
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Control read wrapper on the source side that records `ControlEOF` when the destination closes
/// control without sending `DestinationDone`.
struct ObservingControlRead {
    inner: BoxedRead,
    recorded_eof: bool,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

impl AsyncRead for ObservingControlRead {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() == before && !self.recorded_eof {
                    self.recorded_eof = true;
                    self.trace.lock().unwrap().push("ControlEOF");
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// Plaintext-only transport stream wrapper that attaches [`ObservingControlRead`] when split.
struct TracingTurmoilStream {
    inner: BoxedTransportStream,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

impl AsyncRead for TracingTurmoilStream {
    fn poll_read(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        unreachable!("TracingTurmoilStream is Plaintext-only and must be split via into_split")
    }
}

impl AsyncWrite for TracingTurmoilStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        unreachable!("TracingTurmoilStream is Plaintext-only and must be split via into_split")
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        unreachable!("TracingTurmoilStream is Plaintext-only and must be split via into_split")
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        unreachable!("TracingTurmoilStream is Plaintext-only and must be split via into_split")
    }
}

impl TransportStream for TracingTurmoilStream {
    fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        Ok(std::net::SocketAddr::from(([127, 0, 0, 1], 1)))
    }

    fn into_split(self: Box<Self>) -> (BoxedRead, BoxedWrite) {
        let (read, write) = tokio::io::split(self.inner);
        let read: BoxedRead = Box::new(read);
        let write: BoxedWrite = Box::new(write);
        (
            Box::new(ObservingControlRead {
                inner: read,
                recorded_eof: false,
                trace: self.trace,
            }),
            write,
        )
    }
}

struct TeardownFaultTransport {
    inner: Arc<TurmoilTransport>,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

struct TeardownFaultListener {
    inner: Box<dyn TransportListener>,
    trace: Arc<Mutex<Vec<&'static str>>>,
}

impl TransportListener for TeardownFaultListener {
    fn advertised_addr(&self, bind_ip: Option<&str>) -> anyhow::Result<std::net::SocketAddr> {
        self.inner.advertised_addr(bind_ip)
    }

    fn tunnel_target_ip(&self) -> anyhow::Result<std::net::IpAddr> {
        self.inner.tunnel_target_ip()
    }

    fn accept_control<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
    ) -> BoxFuture<'a, std::io::Result<(BoxedTransportStream, std::net::SocketAddr)>> {
        Box::pin(async move {
            let (stream, addr) = self.inner.accept_control(config).await?;
            Ok((
                BoxedTransportStream::new(TracingTurmoilStream {
                    inner: stream,
                    trace: Arc::clone(&self.trace),
                }),
                addr,
            ))
        })
    }

    fn accept_data(
        &self,
        profile: remote::NetworkProfile,
        keepalive_sec: u64,
    ) -> BoxFuture<'_, std::io::Result<(BoxedTransportStream, std::net::SocketAddr)>> {
        self.inner.accept_data(profile, keepalive_sec)
    }
}

impl Transport for TeardownFaultTransport {
    fn bind_control<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
        bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        Box::pin(async move {
            let inner = self.inner.bind_control(config, bind_ip).await?;
            let listener: Box<dyn TransportListener> = Box::new(TeardownFaultListener {
                inner,
                trace: Arc::clone(&self.trace),
            });
            Ok(listener)
        })
    }

    fn bind_data<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
        bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        self.inner.bind_data(config, bind_ip)
    }

    fn connect_control<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        self.inner.connect_control(addr, config)
    }

    fn connect_control_with_timeout<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        self.inner
            .connect_control_with_timeout(addr, config, timeout)
    }

    fn connect_data(
        &self,
        addr: std::net::SocketAddr,
        profile: remote::NetworkProfile,
        keepalive_sec: u64,
    ) -> BoxFuture<'_, std::io::Result<BoxedTransportStream>> {
        self.inner.connect_data(addr, profile, keepalive_sec)
    }
}

/// Validates the 5-event full-pipeline teardown subset (`DataPrefix` -> `ShortData` ->
/// `{ControlEOF -> SourceError, DestinationError}`), recorded live inside the simulated tasks as
/// each wire event and endpoint error occurs. The full `RemoteTransfer.tla` short-data teardown
/// trace including the `WaitB` gate lives in `rcp/src/source/discovery/tests/trace_teardown.rs`.
fn assert_matches_teardown_order(events: &[&'static str]) {
    let mut seen = std::collections::BTreeSet::new();
    for &event in events {
        assert!(
            !seen.contains(event),
            "duplicate teardown trace event {event:?} in {events:?}"
        );
        let prereqs: &[&str] = match event {
            "DataPrefix" => &[],
            "ShortData" => &["DataPrefix"],
            "ControlEOF" | "DestinationError" => &["ShortData"],
            "SourceError" => &["ControlEOF"],
            other => panic!("unexpected teardown trace event {other:?}"),
        };
        for prereq in prereqs {
            assert!(
                seen.contains(prereq),
                "event {event:?} violated teardown prerequisite {prereq:?} in trace {events:?}"
            );
        }
        seen.insert(event);
    }
    let expected: std::collections::BTreeSet<&str> = [
        "DataPrefix",
        "ShortData",
        "ControlEOF",
        "SourceError",
        "DestinationError",
    ]
    .into_iter()
    .collect();
    assert_eq!(seen, expected, "incomplete teardown trace: {events:?}");
}

#[test]
fn simulated_short_data_teardown_closes_control_without_done_and_fails_both_endpoints()
-> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(src.join("a")).unwrap();
    std::fs::create_dir_all(src.join("b")).unwrap();
    // 16 KiB body guarantees that truncating at 1024 bytes lands strictly inside file payload
    // after the serialized `File` frame header
    std::fs::write(src.join("a/file.bin"), vec![0xab; 16 * 1024]).unwrap();
    std::fs::write(src.join("b/file.bin"), vec![0xcd; 16 * 1024]).unwrap();
    let trace: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let tla_recorder = tla_trace::TransferTraceRecorder::new(dst.clone(), false, false, false);
    let health = TurmoilLinkHealth::healthy();
    let src_transport: Arc<dyn Transport> = Arc::new(TeardownFaultTransport {
        inner: TurmoilTransport::direct("source", Arc::clone(&health)),
        trace: Arc::clone(&trace),
    });
    let dst_transport: Arc<dyn Transport> = Arc::new(TransferTapTransport {
        inner: TurmoilTransport::direct("destination", health),
        recorder: tla_recorder.clone(),
        dry_run: false,
        truncate_first_data: Some(ShortDataTruncation {
            limit: 1024,
            events: Arc::clone(&trace),
            triggered: AtomicBool::new(false),
        }),
    });
    let trace_for_src = Arc::clone(&trace);
    let trace_for_dst = Arc::clone(&trace);
    let tla_for_src = tla_recorder.clone();
    let tla_for_dst = tla_recorder.clone();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(1001)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        default_copy_settings(),
        common::preserve::preserve_none(),
        default_tcp_config(10, 5),
        1,
        SecurityMode::Plaintext,
        src_transport,
        dst_transport,
        EndpointHooks {
            source_peer_connected: None,
            on_source_finish: Some(Arc::new(move |res| {
                tla_for_src.record_source_outcome(res.is_ok());
                if res.is_err() {
                    trace_for_src.lock().unwrap().push("SourceError");
                }
            })),
            on_destination_finish: Some(Arc::new(move |res| {
                tla_for_dst.record_dest_outcome(res.is_ok());
                if res.is_err() {
                    trace_for_dst.lock().unwrap().push("DestinationError");
                }
            })),
            fd_budget: None,
            manifest_cap: None,
            max_files_in_flight: None,
        },
    )?;
    let dst_err = outcome
        .destination_result
        .expect_err("truncated data stream must fail destination");
    assert!(
        format!("{dst_err:#}").contains("unexpected EOF"),
        "expected destination unexpected EOF error, got: {dst_err:#}"
    );
    let src_err = outcome
        .source_result
        .expect_err("control EOF without DestinationDone must fail source");
    assert!(
        format!("{src_err:#}").contains("destination closed control before DestinationDone"),
        "expected source control EOF error without DestinationDone, got: {src_err:#}"
    );
    let recorded = trace.lock().unwrap().clone();
    assert_matches_teardown_order(&recorded);
    let mut headers = ["a/file.bin", "b/file.bin"]
        .into_iter()
        .filter(|file| tla_recorder.file_payload_mode(file).is_some());
    let file = headers
        .next()
        .expect("the truncated stream had a File header");
    assert!(
        headers.next().is_none(),
        "truncation must stop the first file"
    );
    let header = tla_recorder.event_position(&json!({"op": "SourceSendFile", "file": file}));
    let short = tla_recorder.event_position(&json!({"op": "DestShortData", "file": file}));
    let failed = tla_recorder.event_position(&json!({"op": "DestOutcome", "ok": false}));
    assert!(header < short && short < failed);
    tla_recorder.write_if_enabled("short_data_teardown");
    Ok(())
}

const SEEDED_CHAOS_CASES: &[(u64, f64, f64, usize, SecurityMode)] = &[
    (1, 0.0, 1.0, 1, SecurityMode::Tls),
    (2, 0.0, 1.0, 4, SecurityMode::Tls),
    (3, 0.0, 1.0, 2, SecurityMode::AutoDirectTls),
    (4, 0.0, 1.0, 3, SecurityMode::Plaintext),
    (5, 0.03, 0.5, 1, SecurityMode::Tls),
    (6, 0.03, 0.5, 2, SecurityMode::Tls),
    (7, 0.05, 0.4, 4, SecurityMode::Tls),
    (8, 0.08, 0.3, 2, SecurityMode::Tls),
    (9, 0.12, 0.2, 1, SecurityMode::Tls),
    (10, 0.12, 0.2, 4, SecurityMode::AutoDirectTls),
    (11, 0.05, 0.4, 2, SecurityMode::Plaintext),
    (12, 0.10, 0.25, 3, SecurityMode::Plaintext),
    (13, 0.04, 0.5, 2, SecurityMode::SshLoopbackHmac),
    (14, 0.08, 0.3, 4, SecurityMode::SshLoopbackHmac),
    (15, 0.06, 0.4, 2, SecurityMode::AutoSshLoopbackHmac),
    (16, 0.15, 0.2, 4, SecurityMode::Tls),
];

fn verify_seeded_chaos_outcome(
    outcome: &SimCopyOutcome,
    dst: &Path,
    expected_tree: &BTreeMap<PathBuf, TreeEntry>,
    seed: u64,
    fail_rate: f64,
    mode: SecurityMode,
) -> bool {
    let completed = match (&outcome.source_result, &outcome.destination_result) {
        (Ok(_), Ok((_, dst_summary))) => {
            assert_eq!(
                snapshot_tree(dst),
                *expected_tree,
                "silent corruption on seed={seed}, fail_rate={fail_rate}, mode={mode:?}"
            );
            assert_eq!(
                dst_summary.files_copied, 6,
                "wrong summary count on seed={seed}, mode={mode:?}"
            );
            true
        }
        (Err(_), Ok((_, dst_summary))) => {
            // destination may only report Ok if it received and wrote every entry intact
            assert_eq!(
                snapshot_tree(dst),
                *expected_tree,
                "destination returned Ok with incomplete/corrupted tree on seed={seed}, fail_rate={fail_rate}, mode={mode:?} (source_err={:?})",
                outcome.source_result
            );
            assert_eq!(
                dst_summary.files_copied, 6,
                "wrong summary count on seed={seed}, mode={mode:?}"
            );
            false
        }
        (Ok(_), Err(_)) => {
            // source only returns Ok after receiving DestinationDone, so destination must have
            // written the complete byte-identical tree before any post-Done control tear error
            assert_eq!(
                snapshot_tree(dst),
                *expected_tree,
                "source returned Ok with incomplete/corrupted destination tree on seed={seed}, fail_rate={fail_rate}, mode={mode:?} (dst_err={:?})",
                outcome.destination_result
            );
            false
        }
        (Err(_), Err(_)) => false,
    };
    if fail_rate == 0.0 {
        assert!(
            outcome.source_result.is_ok() && outcome.destination_result.is_ok(),
            "zero-loss seed={seed} ({mode:?}) must succeed: src={:?} dst={:?}",
            outcome.source_result,
            outcome.destination_result
        );
    }
    completed
}

#[test]
fn simulated_seeded_chaos_upholds_no_hang_and_no_silent_corruption_invariants() -> turmoil::Result {
    // 16 deterministic seeds sweeping healthy high-jitter transfers and random TCP link breaks
    // across mTLS 1.3, Auto, SSH-HMAC, and plaintext with varied connection pool sizes
    let mut completed_ok = 0usize;
    let mut failed_cleanly = 0usize;
    for &(seed, fail_rate, repair_rate, max_conns, mode) in SEEDED_CHAOS_CASES {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 6, 8 * 1024);
        let expected_tree = snapshot_tree(&src);
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .min_message_latency(Duration::from_millis(2))
            .max_message_latency(Duration::from_millis(25))
            .fail_rate(fail_rate)
            .repair_rate(repair_rate)
            .rng_seed(seed)
            .build();
        let health = if fail_rate > 0.0 {
            TurmoilLinkHealth::lossy()
        } else {
            TurmoilLinkHealth::healthy()
        };
        let loopback = matches!(
            mode,
            SecurityMode::SshLoopbackHmac | SecurityMode::AutoSshLoopbackHmac
        );
        let src_transport: Arc<dyn Transport> = if loopback {
            TurmoilTransport::simulated_ssh_loopback("source", Arc::clone(&health))
        } else {
            TurmoilTransport::direct("source", Arc::clone(&health))
        };
        let dst_transport: Arc<dyn Transport> = if loopback {
            TurmoilTransport::simulated_ssh_loopback("destination", health)
        } else {
            TurmoilTransport::direct("destination", health)
        };
        let outcome = run_simulated_pair(
            sim,
            src,
            dst.clone(),
            default_copy_settings(),
            common::preserve::preserve_none(),
            default_tcp_config(6, 3),
            max_conns,
            mode,
            src_transport,
            dst_transport,
            EndpointHooks::default(),
        )
        .unwrap_or_else(|e| {
            panic!(
                "simulation hung or failed harness (seed={seed}, fail_rate={fail_rate}, mode={mode:?}): {e}"
            )
        });
        if verify_seeded_chaos_outcome(&outcome, &dst, &expected_tree, seed, fail_rate, mode) {
            completed_ok += 1;
        } else {
            failed_cleanly += 1;
        }
    }
    assert!(
        completed_ok >= 4,
        "expected at least the 4 zero-loss cases to succeed, got {completed_ok}"
    );
    assert!(
        failed_cleanly >= 1,
        "expected fault-injected seeds to exercise failure paths, got {failed_cleanly}"
    );
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end turmoil source host crash scenario setting up both endpoints and stepping until mid-transfer crash"
)]
fn simulated_source_host_crash_fails_destination_cleanly() -> turmoil::Result {
    install_crypto_provider();
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 12, 32 * 1024);
    let src_cert = Arc::new(generate_self_signed_cert().unwrap());
    let dst_cert = Arc::new(generate_self_signed_cert().unwrap());
    let src_auth = PeerAuth::Tls {
        peer_fingerprint: dst_cert.fingerprint,
    };
    let dst_auth = PeerAuth::Tls {
        peer_fingerprint: src_cert.fingerprint,
    };
    let (hello_tx, hello_rx) = oneshot::channel::<SourceMasterHello>();
    let hello_tx = Arc::new(Mutex::new(Some(hello_tx)));
    let health = TurmoilLinkHealth::healthy();
    let dst_progress = Arc::new(common::progress::Progress::new());
    let dest_out: EndpointOutcome = Arc::new(Mutex::new(None));
    let (src_concurrency, src_admission) = remote_concurrency(2);
    let (dst_concurrency, dst_admission) = remote_concurrency(2);
    let settings = default_copy_settings();
    let preserve = common::preserve::preserve_none();
    let tcp_config = default_tcp_config(5, 3);
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(5))
        .max_message_latency(Duration::from_millis(15))
        .rng_seed(1101)
        .build();
    let src_settings = settings.clone();
    let src_tcp = tcp_config.clone();
    let src_cert_c = Arc::clone(&src_cert);
    let health_src = Arc::clone(&health);
    sim.host("source", move || {
        let src_c = src.clone();
        let dst_c = dst.clone();
        let src_settings = src_settings.clone();
        let src_tcp = src_tcp.clone();
        let src_cert_c = Arc::clone(&src_cert_c);
        let src_auth_c = src_auth.clone();
        let hello_tx = Arc::clone(&hello_tx);
        let health_src = Arc::clone(&health_src);
        async move {
            let (master_tx, master_rx) = remote::stdio::daemon_control_channel();
            let (_trace_tx, trace_rx) = tokio::sync::mpsc::unbounded_channel();
            let (writer_end, reader_end) = tokio::io::duplex(8 * 1024);
            let writer_shutdown = CancellationToken::new();
            let writer_task = tokio::spawn(remote::stdio::run_daemon_stdout_writer(
                master_rx,
                trace_rx,
                SendStream::new(writer_end),
                writer_shutdown.clone(),
            ));
            let hello_task = tokio::spawn(async move {
                let mut recv = RecvStream::new(reader_end);
                if let Ok(Some(RcpdToMaster::SourceHello(hello))) =
                    recv.recv_object::<RcpdToMaster>().await
                    && let Some(tx) = hello_tx.lock().unwrap().take()
                {
                    let _ = tx.send(hello);
                }
                while let Ok(Some(_)) = recv.recv_object::<RcpdToMaster>().await {}
            });
            let peer_connected = AtomicBool::new(false);
            let _ = Box::pin(common::task_scope::scope_progress(
                Arc::new(common::progress::Progress::new()),
                common::task_scope::scope_tasks(run_source_with_transport(
                    &master_tx,
                    &src_c,
                    &dst_c,
                    &src_settings,
                    ExtendedMetadataCapture::default(),
                    &src_tcp,
                    src_concurrency,
                    src_admission,
                    common::FilesInFlightSource::Explicit,
                    None,
                    Duration::from_secs(src_tcp.conn_timeout_sec),
                    Some(src_cert_c.as_ref()),
                    &src_auth_c,
                    &peer_connected,
                    TurmoilTransport::direct("source", health_src),
                )),
            ))
            .await;
            writer_shutdown.cancel();
            drop(master_tx);
            let _ = writer_task.await;
            let _ = hello_task.await;
            Ok(())
        }
    });
    let dest_out_c = Arc::clone(&dest_out);
    let dst_progress_c = Arc::clone(&dst_progress);
    let health_dst = Arc::clone(&health);
    sim.client("destination", async move {
        let hello = hello_rx.await.expect("source hello");
        let (master_tx, _master_rx) = remote::stdio::daemon_control_channel();
        let cleanup = remote::RemoteCleanup::new()?;
        let peer_connected = Arc::new(AtomicBool::new(false));
        let res = Box::pin(common::task_scope::scope_progress(
            dst_progress_c,
            common::task_scope::scope_tasks(run_destination_with_transport(
                &hello.control_addr,
                &[hello.data_addr],
                &hello.server_name,
                &settings,
                10_000,
                &preserve,
                &tcp_config,
                dst_concurrency,
                dst_admission,
                Some(dst_cert.as_ref()),
                &dst_auth,
                &DestinationTransport::Direct,
                &master_tx,
                None,
                &cleanup,
                &peer_connected,
                TurmoilTransport::direct("destination", health_dst),
            )),
        ))
        .await;
        cleanup.finish();
        *dest_out_c.lock().unwrap() = Some(res);
        Ok(())
    });
    let mut crashed_after_files = None;
    while !sim.step()? {
        let received = dst_progress.files_copied.get();
        if crashed_after_files.is_none() && received >= 2 {
            health.set_impaired(true);
            sim.crash("source");
            crashed_after_files = Some(received);
        }
    }
    let received_at_crash = crashed_after_files
        .expect("source host should have been crashed after destination received >=2 files");
    assert!(
        received_at_crash < 12,
        "crash should happen mid-transfer before all 12 files finish, happened at {received_at_crash}"
    );
    let dst_res = dest_out
        .lock()
        .unwrap()
        .take()
        .expect("destination must finish after source crash");
    assert!(
        dst_res.is_err(),
        "destination must fail cleanly when source host crashes mid-transfer, got: {dst_res:?}"
    );
    Ok(())
}

#[expect(
    variant_size_differences,
    reason = "test-only stream discriminator; Control holds a single bool while Data carries an optional 24-byte truncation handle"
)]
enum TransferStreamKind {
    Control {
        dry_run: bool,
    },
    Data {
        truncate: Option<(usize, Arc<Mutex<Vec<&'static str>>>)>,
    },
}

struct TransferTapStream {
    inner: BoxedTransportStream,
    recorder: tla_trace::TransferTraceRecorder,
    kind: TransferStreamKind,
}

impl AsyncRead for TransferTapStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for TransferTapStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl TransportStream for TransferTapStream {
    fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        // plaintext-only tap (`BoxedTransportStream::peer_addr` is `pub(crate)` in `remote`)
        Ok(std::net::SocketAddr::from(([127, 0, 0, 1], 1)))
    }

    fn into_split(self: Box<Self>) -> (BoxedRead, BoxedWrite) {
        let (read_half, write_half) = tokio::io::split(self.inner);
        match self.kind {
            TransferStreamKind::Control { dry_run } => self.recorder.tap_destination_control(
                Box::new(read_half),
                Box::new(write_half),
                dry_run,
            ),
            TransferStreamKind::Data { truncate } => {
                let base_read: BoxedRead = match truncate {
                    Some((remaining_before_eof, trace)) => Box::new(TruncatingDataRead {
                        inner: Box::new(read_half),
                        remaining_before_eof,
                        truncated: false,
                        trace,
                    }),
                    None => Box::new(read_half),
                };
                (
                    self.recorder.tap_destination_data(base_read),
                    Box::new(write_half),
                )
            }
        }
    }
}

struct ShortDataTruncation {
    limit: usize,
    events: Arc<Mutex<Vec<&'static str>>>,
    triggered: AtomicBool,
}

struct TransferTapTransport {
    inner: Arc<dyn Transport>,
    recorder: tla_trace::TransferTraceRecorder,
    dry_run: bool,
    truncate_first_data: Option<ShortDataTruncation>,
}

impl Transport for TransferTapTransport {
    fn bind_control<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
        bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        self.inner.bind_control(config, bind_ip)
    }

    fn bind_data<'a>(
        &'a self,
        config: &'a remote::TcpConfig,
        bind_ip: Option<&'a str>,
    ) -> BoxFuture<'a, anyhow::Result<Box<dyn TransportListener>>> {
        self.inner.bind_data(config, bind_ip)
    }

    fn connect_control<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        Box::pin(async move {
            let stream = self.inner.connect_control(addr, config).await?;
            Ok(BoxedTransportStream::new(TransferTapStream {
                inner: stream,
                recorder: self.recorder.clone(),
                kind: TransferStreamKind::Control {
                    dry_run: self.dry_run,
                },
            }))
        })
    }

    fn connect_control_with_timeout<'a>(
        &'a self,
        addr: std::net::SocketAddr,
        config: &'a remote::TcpConfig,
        timeout: Duration,
    ) -> BoxFuture<'a, anyhow::Result<BoxedTransportStream>> {
        Box::pin(async move {
            let stream = self
                .inner
                .connect_control_with_timeout(addr, config, timeout)
                .await?;
            Ok(BoxedTransportStream::new(TransferTapStream {
                inner: stream,
                recorder: self.recorder.clone(),
                kind: TransferStreamKind::Control {
                    dry_run: self.dry_run,
                },
            }))
        })
    }

    fn connect_data(
        &self,
        addr: std::net::SocketAddr,
        profile: remote::NetworkProfile,
        keepalive_sec: u64,
    ) -> BoxFuture<'_, std::io::Result<BoxedTransportStream>> {
        Box::pin(async move {
            let stream = self
                .inner
                .connect_data(addr, profile, keepalive_sec)
                .await?;
            self.recorder.record_data_stream_opened();
            let truncate = match &self.truncate_first_data {
                Some(cfg) if !cfg.triggered.swap(true, Ordering::AcqRel) => {
                    Some((cfg.limit, Arc::clone(&cfg.events)))
                }
                _ => None,
            };
            Ok(BoxedTransportStream::new(TransferTapStream {
                inner: stream,
                recorder: self.recorder.clone(),
                kind: TransferStreamKind::Data { truncate },
            }))
        })
    }
}

fn traced_transfer_endpoints(
    dst: &Path,
    settings: &common::copy::Settings,
    fd_budget: Option<u64>,
    health: Arc<TurmoilLinkHealth>,
) -> (
    tla_trace::TransferTraceRecorder,
    Arc<dyn Transport>,
    EndpointHooks,
) {
    let dry_run = settings.dry_run.is_some();
    let allow_manifests = settings.overwrite || settings.ignore_existing;
    let allow_content_hash =
        settings.overwrite && !settings.ignore_existing && settings.overwrite_compare.content;
    let recorder = tla_trace::TransferTraceRecorder::new(
        dst.to_owned(),
        dry_run,
        settings.fail_early,
        allow_manifests,
    )
    .with_content_hash(allow_content_hash)
    .with_delete(settings.delete.is_some());
    let dst_transport: Arc<dyn Transport> = Arc::new(TransferTapTransport {
        inner: TurmoilTransport::direct("destination", health),
        recorder: recorder.clone(),
        dry_run,
        truncate_first_data: None,
    });
    let rec_src = recorder.clone();
    let rec_dst = recorder.clone();
    let hooks = EndpointHooks {
        on_source_finish: Some(Arc::new(move |res| {
            rec_src.record_source_outcome(res.is_ok());
        })),
        on_destination_finish: Some(Arc::new(move |res| rec_dst.record_dest_result(res))),
        fd_budget,
        ..Default::default()
    };
    (recorder, dst_transport, hooks)
}

#[expect(
    clippy::too_many_arguments,
    reason = "test helper threads per-case scenario, paths, settings, and transport directly to run_simulated_pair"
)]
fn run_traced_transfer_case(
    scenario: &str,
    src: PathBuf,
    dst: PathBuf,
    settings: common::copy::Settings,
    max_connections: usize,
    fd_budget: Option<u64>,
    seed: u64,
    health: Arc<TurmoilLinkHealth>,
    src_transport: Arc<dyn Transport>,
) -> turmoil::Result<(SimCopyOutcome, tla_trace::TransferTraceRecorder)> {
    let (recorder, dst_transport, hooks) =
        traced_transfer_endpoints(&dst, &settings, fd_budget, health);
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .min_message_latency(Duration::from_millis(2))
        .max_message_latency(Duration::from_millis(8))
        .rng_seed(seed)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        max_connections,
        SecurityMode::Plaintext,
        src_transport,
        dst_transport,
        hooks,
    )?;
    recorder.write_if_enabled(scenario);
    Ok((outcome, recorder))
}

fn run_tla_write_failure_child(root: &Path, file_limit: usize, small: &[u8]) -> turmoil::Result {
    let limit = libc::rlimit {
        rlim_cur: file_limit as libc::rlim_t,
        rlim_max: file_limit as libc::rlim_t,
    };
    // SAFETY: this child runs only this test and owns its SIGXFSZ disposition.
    let prev_sigxfsz = unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    assert_ne!(prev_sigxfsz, libc::SIG_ERR);
    // SAFETY: `limit` is a valid `libc::rlimit` and this isolated child owns its RLIMIT_FSIZE.
    let setrlimit_rc = unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const limit) };
    assert_eq!(setrlimit_rc, 0);
    let copy = |scenario, src: &str, dst: &str, seed| -> turmoil::Result<_> {
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            scenario,
            root.join(src),
            root.join(dst),
            default_copy_settings(),
            1,
            None,
            seed,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        outcome.source_result?;
        let error = outcome
            .destination_result
            .unwrap_err()
            .downcast::<common::copy::Error>()?;
        assert!(
            error
                .source
                .is::<remote::streams::PayloadConsumedOnWriteError>()
        );
        assert_eq!(
            error
                .source
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::EFBIG)
        );
        let done = rec.event_position(&json!({"op": "DestSendDone"}));
        let succeeded = rec.event_position(&json!({"op": "SourceOutcome", "ok": true}));
        assert!(done < succeeded);
        Ok((error.summary, rec, done))
    };
    let (summary, rec, done) = copy(
        "destination_write_failure_collect_errors",
        "src",
        "dst",
        2010,
    )?;
    assert_eq!((summary.files_copied, summary.bytes_copied), (0, 0));
    let header = rec.event_position(&json!({"op": "SourceSendFile", "file": "."}));
    let payload = rec.event_position(&json!({"op": "DestRecvFilePayload", "file": "."}));
    let failed = rec.event_position(&json!({
        "op": "DestOutcome", "ok": false, "recoverable_files": ["."]
    }));
    assert!(header < payload && payload < done && done < failed);
    let (summary, rec, done) = copy(
        "directory_write_failure_collect_errors",
        "src-tree",
        "dst-tree",
        2011,
    )?;
    assert_eq!(
        (summary.files_copied, summary.bytes_copied),
        (1, small.len() as u64)
    );
    assert_eq!(summary.directories_created, 1);
    let ready = rec.event_position(&json!({"op": "DestSendReady", "dir": "."}));
    let release = rec.event_position(&json!({"op": "DestSendRelease", "dir": "."}));
    for file in ["large", "small"] {
        let header = rec.event_position(&json!({"op": "SourceSendFile", "file": file}));
        let payload = rec.event_position(&json!({"op": "DestRecvFilePayload", "file": file}));
        assert!(
            ready < header && header < payload && payload < release,
            "{file}"
        );
    }
    // the directory's error carries no file path. Both complete payloads were visible on the wire.
    let failed = rec.event_position(&json!({"op": "DestOutcome", "ok": false}));
    assert!(release < done && done < failed);
    Ok(())
}

#[test]
fn simulated_tla_destination_write_failure() -> turmoil::Result {
    const FIXTURE: &str = "RCP_TLA_FILE_SIZE_LIMIT_FIXTURE";
    const FILE_LIMIT: usize = 8 * 1024;
    const SMALL: &[u8] = b"complete sibling";
    let Some(fixture) = std::env::var_os(FIXTURE) else {
        // setrlimit and SIGXFSZ are process-wide. Create the sources before the child installs
        // its limit and inspect both partial files after its real destination writes.
        let tmp = tempfile::tempdir()?;
        std::fs::write(tmp.path().join("src"), vec![0xab; FILE_LIMIT + 1])?;
        let tree = tmp.path().join("src-tree");
        std::fs::create_dir(&tree)?;
        std::fs::write(tree.join("small"), SMALL)?;
        std::fs::write(tree.join("large"), vec![0xcd; FILE_LIMIT + 1])?;
        let child = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "simulated_tla_destination_write_failure",
                "--nocapture",
            ])
            .env(FIXTURE, tmp.path())
            .output()?;
        assert!(
            child.status.success(),
            "isolated copy failed\n{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        assert_eq!(
            std::fs::read(tmp.path().join("dst"))?,
            vec![0xab; FILE_LIMIT]
        );
        let copied = tmp.path().join("dst-tree");
        assert_eq!(std::fs::read(copied.join("small"))?, SMALL);
        assert_eq!(std::fs::read(copied.join("large"))?, vec![0xcd; FILE_LIMIT]);
        return Ok(());
    };
    run_tla_write_failure_child(Path::new(&fixture), FILE_LIMIT, SMALL)
}

#[test]
fn simulated_tla_symlink_creation_failure() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::os::unix::fs::symlink("target", &src)?;
    std::fs::write(&dst, b"existing file")?;
    let health = TurmoilLinkHealth::healthy();
    let (outcome, rec) = run_traced_transfer_case(
        "symlink_creation_failure_collect_errors",
        src,
        dst.clone(),
        default_copy_settings(),
        1,
        None,
        2012,
        Arc::clone(&health),
        TurmoilTransport::direct("source", health),
    )?;
    outcome.source_result?;
    let error = outcome
        .destination_result
        .unwrap_err()
        .downcast::<common::copy::Error>()?;
    assert!(format!("{:#}", error.source).contains(&format!("failed creating symlink {dst:?}")));
    assert_eq!(
        error
            .source
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .raw_os_error(),
        Some(libc::EEXIST)
    );
    assert_eq!(
        (
            error.summary.symlinks_created,
            error.summary.symlinks_unchanged
        ),
        (0, 0)
    );
    assert!(std::fs::symlink_metadata(&dst)?.is_file());
    assert_eq!(std::fs::read(&dst)?, b"existing file");
    let link = rec.event_position(&json!({"op": "DestRecvSymlink", "file": "."}));
    let done = rec.event_position(&json!({"op": "DestSendDone"}));
    let failed = rec.event_position(&json!({"op": "DestOutcome", "ok": false}));
    let succeeded = rec.event_position(&json!({"op": "SourceOutcome", "ok": true}));
    assert!(link < done && done < failed && done < succeeded);
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "sequential suite of 14 end-to-end RemoteTransfer.tla wire-trace scenarios kept under one named test entry point"
)]
fn simulated_tla_transfer_protocol_traces() -> turmoil::Result {
    // 1. full tree with nested dirs, empty dir, zero-byte file, regular files, and symlink
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 6, 4 * 1024);
        std::fs::write(src.join("zero.bin"), b"").unwrap();
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "full_tree_happy",
            src.clone(),
            dst.clone(),
            default_copy_settings(),
            2,
            None,
            2001,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        assert!(rec.saw_op("DestSendLimits"));
        let done = rec.event_position(&json!({"op": "DestSendDone"}));
        for file in ["alpha/file_00.bin", "zero.bin"] {
            let header = rec.event_position(&json!({"op": "SourceSendFile", "file": file}));
            let bytes = rec.event_position(&json!({"op": "DestRecvFilePayload", "file": file}));
            assert!(header < bytes && bytes < done, "{file}");
        }
        let link =
            rec.event_position(&json!({"op": "DestRecvSymlink", "file": "alpha/link_to_first"}));
        assert!(link < done);
        assert_eq!(outcome.destination_progress.symlinks_created.get(), 1);
    }
    // 2. two normal ancestors force a reserve scan with two siblings and overlapping lifetimes
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        let mut siblings = ["d1/d2/left", "d1/d2/right"];
        for dir in siblings {
            std::fs::create_dir_all(src.join(dir))?;
            std::fs::write(src.join(dir).join("payload"), dir)?;
        }
        // hold the only data stream until both directories exist. The first child's outstanding
        // payload keeps its lifetime after End while discovery starts its sibling.
        let destinations = siblings.map(|dir| dst.join(dir));
        let before_data: DataAcceptHook = Arc::new(move || {
            let destinations = destinations.clone();
            Box::pin(async move {
                while !destinations.iter().all(|dir| dir.is_dir()) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
        });
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "tight_credit_reserve_lane",
            src.clone(),
            dst.clone(),
            default_copy_settings(),
            1,
            Some(47),
            2002,
            Arc::clone(&health),
            TurmoilTransport::with_hooks("source", health, None, Some(before_data), None, None),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        assert_eq!(rec.limits(), (2, 3));
        let begin = |dir, class| {
            rec.event_position(&json!({"op": "DestRecvBegin", "dir": dir, "class": class}))
        };
        let end = |dir, count| {
            rec.event_position(&json!({"op": "DestRecvEnd", "dir": dir, "count": count}))
        };
        assert!(begin(".", "Normal") < begin("d1", "Normal"));
        assert!(begin("d1", "Normal") < begin("d1/d2", "Reserve"));
        siblings.sort_by_key(|dir| begin(dir, "Reserve"));
        let [first, second] = siblings;
        assert!(begin("d1/d2", "Reserve") < begin(first, "Reserve"));
        assert!(begin(first, "Reserve") < end(first, 1));
        assert!(end(first, 1) < begin(second, "Reserve"));
        assert!(begin(second, "Reserve") < end(second, 1));
        assert!(end(second, 1) < end("d1/d2", 2));
        let release = rec.event_position(&json!({"op": "DestSendRelease", "dir": first}));
        assert!(begin(second, "Reserve") < release);
    }
    // 3. overwrite mode emitting DirectoryManifestChunk before DirectoryReady and FileUnchanged
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("dir")).unwrap();
        std::fs::create_dir_all(dst.join("dir")).unwrap();
        std::fs::write(src.join("dir/same.bin"), b"identical-content").unwrap();
        std::fs::write(src.join("dir/changed.bin"), b"new-content-longer").unwrap();
        std::fs::write(src.join("dir/added.bin"), b"brand-new").unwrap();
        std::fs::write(dst.join("dir/same.bin"), b"identical-content").unwrap();
        let src_mtime = std::fs::metadata(src.join("dir/same.bin"))
            .unwrap()
            .modified()
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(dst.join("dir/same.bin"))
            .unwrap()
            .set_modified(src_mtime)
            .unwrap();
        std::fs::write(dst.join("dir/changed.bin"), b"old").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "overwrite_manifest_unchanged",
            src.clone(),
            dst.clone(),
            settings,
            2,
            None,
            2003,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        let manifest = rec.event_position(&json!({"op": "DestSendManifestChunk", "dir": "dir"}));
        let ready = rec.event_position(&json!({"op": "DestSendReady", "dir": "dir"}));
        let unchanged = rec.event_position(&json!({
            "op": "DestProcessLeaf", "file": "dir/same.bin", "outcome": "unchanged"
        }));
        assert!(manifest < ready && ready < unchanged);
    }
    // 4. rejected directory subtree (regular file collides with directory on destination)
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("blocked/nested")).unwrap();
        std::fs::create_dir_all(src.join("ok_dir")).unwrap();
        std::fs::write(src.join("blocked/nested/leaf.bin"), b"skipped-leaf").unwrap();
        std::fs::write(src.join("ok_dir/good.bin"), b"copied-good").unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        std::fs::write(dst.join("blocked"), b"existing-file-blocks-dir").unwrap();
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "rejected_subtree_collect_errors",
            src,
            dst.clone(),
            default_copy_settings(),
            2,
            None,
            2004,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_err(),
            "destination must report collected directory rejection error"
        );
        assert_eq!(
            std::fs::read(dst.join("ok_dir/good.bin")).unwrap(),
            b"copied-good"
        );
        assert_eq!(
            std::fs::read(dst.join("blocked"))?,
            b"existing-file-blocks-dir"
        );
        let skipped = rec.event_position(&json!({"op": "DestSendSkipped", "dir": "blocked"}));
        let release = rec.event_position(&json!({"op": "DestSendRelease", "dir": "blocked"}));
        let ready = rec.event_position(&json!({"op": "DestSendReady", "dir": "ok_dir"}));
        let header =
            rec.event_position(&json!({"op": "SourceSendFile", "file": "ok_dir/good.bin"}));
        let done = rec.event_position(&json!({"op": "DestSendDone"}));
        assert!(skipped < release && release < done);
        assert!(ready < header && header < done);
    }
    // 5. reserve depth exhaustion in collect-errors mode -> FileSkipped + DestinationDone
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("a/b/c/d/too_deep")).unwrap();
        std::fs::create_dir_all(src.join("ok")).unwrap();
        std::fs::write(src.join("a/b/c/d/too_deep/leaf.bin"), b"unreachable").unwrap();
        std::fs::write(src.join("ok/good.bin"), b"copied-ok").unwrap();
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "reserve_depth_collect_errors",
            src,
            dst.clone(),
            default_copy_settings(),
            1,
            Some(45),
            2005,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(
            outcome.source_result.is_err(),
            "source must report collected ReservedDepthExhausted error"
        );
        assert!(
            outcome.destination_result.is_ok(),
            "destination must complete cleanly when source settles with FileSkipped: {:?}",
            outcome.destination_result
        );
        assert_eq!(
            std::fs::read(dst.join("ok/good.bin")).unwrap(),
            b"copied-ok"
        );
        assert!(rec.saw_reserve_begin());
        assert!(
            rec.saw_leaf_outcome("skipped"),
            "reserve depth exhaustion in collect-errors mode must emit FileSkipped"
        );
        assert!(rec.saw_op("DestSendDone"));
    }
    // 6. reserve depth exhaustion with --fail-early -> aborts without FileSkipped or Done
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("a/b/c/d/too_deep")).unwrap();
        std::fs::write(src.join("a/b/c/d/too_deep/leaf.bin"), b"unreachable").unwrap();
        let mut settings = default_copy_settings();
        settings.fail_early = true;
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "reserve_depth_fail_early",
            src,
            dst,
            settings,
            1,
            Some(45),
            2006,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_err());
        assert!(outcome.destination_result.is_err());
        assert!(
            !rec.saw_op("DestSendDone"),
            "fail-early abort must not emit DestinationDone"
        );
    }
    // 7. dry-run preview mode (DryRunReady -> DiscoveryComplete -> DestinationDone)
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 4, 2 * 1024);
        let mut settings = default_copy_settings();
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "dry_run_preview",
            src,
            dst.clone(),
            settings,
            2,
            None,
            2007,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert!(!dst.exists(), "dry-run must not materialize destination");
        assert!(rec.saw_op("DestRecvDryRunReady"));
        assert!(rec.saw_op("DestSendDone"));
    }
    // 8. mid-transfer link partition tears down both endpoints without DestinationDone
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        populate_sample_tree(&src, 6, 32 * 1024);
        let health = TurmoilLinkHealth::healthy();
        let health_hook = Arc::clone(&health);
        let data_bytes = Arc::new(AtomicUsize::new(0));
        let partitioned = Arc::new(AtomicBool::new(false));
        let on_data_write: ByteHookFn = Arc::new(move |n| {
            let total = data_bytes.fetch_add(n, Ordering::AcqRel) + n;
            if total >= 24 * 1024 && !partitioned.swap(true, Ordering::AcqRel) {
                health_hook.set_impaired(true);
                turmoil::partition("source", "destination");
            }
        });
        let src_transport: Arc<dyn Transport> = TurmoilTransport::with_hooks(
            "source",
            Arc::clone(&health),
            None,
            None,
            None,
            Some(on_data_write),
        );
        let (outcome, rec) = run_traced_transfer_case(
            "mid_transfer_partition",
            src,
            dst,
            default_copy_settings(),
            2,
            None,
            2008,
            health,
            src_transport,
        )?;
        assert!(outcome.source_result.is_err());
        assert!(outcome.destination_result.is_err());
        assert!(
            !rec.saw_op("DestSendDone"),
            "mid-transfer partition must not emit DestinationDone"
        );
    }
    // 9. sparse files (mixed + all-hole) followed by a nonempty Raw file on one reused data stream
    {
        use std::os::unix::fs::{FileExt as _, MetadataExt as _};
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        // 8 MiB sparse fixtures leave 2 MiB-aligned holes even on THP tmpfs, with far fewer wire
        // bytes than logical size so a Raw-only tap would misalign on the following File header.
        let logical: u64 = 8 * 1024 * 1024;
        let sparse_limit: u64 = 6 * 1024 * 1024;
        {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(src.join("sparse.bin"))
                .unwrap();
            file.set_len(logical).unwrap();
            file.write_all_at(b"HEAD-SPARSE", 0).unwrap();
            file.write_all_at(b"TAIL-SPARSE", 4 * 1024 * 1024).unwrap();
            file.sync_all().unwrap();
        }
        {
            let file = std::fs::File::create(src.join("all_hole.bin")).unwrap();
            file.set_len(logical).unwrap();
            file.sync_all().unwrap();
        }
        std::fs::write(src.join("sub/dense.bin"), vec![0x5Au8; 64 * 1024]).unwrap();
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "sparse_then_raw_reused_stream",
            src.clone(),
            dst.clone(),
            default_copy_settings(),
            1,
            None,
            2009,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        assert!(
            std::fs::metadata(dst.join("sparse.bin")).unwrap().blocks() * 512 < sparse_limit,
            "traced sparse.bin must stay sparse on destination"
        );
        assert!(
            std::fs::metadata(dst.join("all_hole.bin"))
                .unwrap()
                .blocks()
                * 512
                < sparse_limit,
            "traced all_hole.bin must stay sparse on destination"
        );
        assert_eq!(
            rec.data_streams_opened(),
            1,
            "all files must share one reused data stream"
        );
        assert_eq!(
            rec.file_payload_mode("sparse.bin"),
            Some(remote::protocol::FilePayloadMode::SparseExtents)
        );
        assert_eq!(
            rec.file_payload_mode("all_hole.bin"),
            Some(remote::protocol::FilePayloadMode::SparseExtents)
        );
        assert_eq!(
            rec.file_payload_mode("sub/dense.bin"),
            Some(remote::protocol::FilePayloadMode::Raw)
        );
        let completed = rec.received_payloads();
        let sparse_pos = completed
            .iter()
            .position(|f| f == "sparse.bin")
            .expect("tap must emit FileComplete for sparse.bin");
        let hole_pos = completed
            .iter()
            .position(|f| f == "all_hole.bin")
            .expect("tap must emit FileComplete for all_hole.bin");
        let dense_pos = completed
            .iter()
            .position(|f| f == "sub/dense.bin")
            .expect("tap must emit FileComplete for sub/dense.bin");
        assert!(
            sparse_pos < dense_pos && hole_pos < dense_pos,
            "sparse files must complete before the following Raw file on the reused stream: {completed:?}"
        );
        assert!(
            !rec.saw_op("DestShortData"),
            "sparse-then-raw stream must not report ShortData"
        );
        assert!(rec.saw_op("DestSendDone"));
    }
    // 10. --delete mirror with --skip-specials, manifest-unchanged files, and exclude protection
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        std::fs::create_dir_all(dst.join("sub")).unwrap();
        std::fs::create_dir_all(dst.join("stale_dir")).unwrap();
        std::fs::write(src.join("keep.txt"), b"updated-content").unwrap();
        std::fs::write(src.join("sub/same.txt"), b"unchanged").unwrap();
        std::fs::write(dst.join("sub/same.txt"), b"unchanged").unwrap();
        // align mtime so destination manifest skips transferring sub/same.txt via FileUnchanged
        let same_mtime = std::fs::metadata(src.join("sub/same.txt"))
            .unwrap()
            .modified()
            .unwrap();
        let dst_same = std::fs::File::options()
            .write(true)
            .open(dst.join("sub/same.txt"))
            .unwrap();
        dst_same.set_modified(same_mtime).unwrap();
        drop(dst_same);
        // source special file skipped via --skip-specials must protect same-named dst entry
        let _sock = std::os::unix::net::UnixListener::bind(src.join("sub/sock_keep")).unwrap();
        std::fs::write(dst.join("sub/sock_keep"), b"protected-by-skip-specials").unwrap();
        // excluded files are protected by default without --delete-excluded
        std::fs::write(dst.join("keep.log"), b"excluded-protected").unwrap();
        std::fs::write(dst.join("sub/nested.log"), b"excluded-protected").unwrap();
        // extraneous entries that must be deleted (plus an extraneous dir containing an excluded
        // file so common::rm skips the excluded file and increments rm_summary.files_skipped)
        std::fs::create_dir_all(dst.join("extra_with_log")).unwrap();
        std::fs::write(
            dst.join("extra_with_log/keep.log"),
            b"protected-in-extra-dir",
        )
        .unwrap();
        std::fs::write(dst.join("extra_with_log/remove.txt"), b"delete-me").unwrap();
        std::fs::write(dst.join("root-stale.txt"), b"delete-me").unwrap();
        std::fs::write(dst.join("sub/sub-stale.txt"), b"delete-me").unwrap();
        std::fs::write(dst.join("stale_dir/orphan.txt"), b"delete-me").unwrap();
        let mut filter = common::filter::FilterSettings::new();
        filter.add_exclude("*.log").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.skip_specials = true;
        settings.filter = Some(filter);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "delete_mirror_with_skip_specials_and_excludes",
            src,
            dst.clone(),
            settings,
            2,
            None,
            2010,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome
            .destination_result
            .expect("destination should succeed");
        assert!(!dst.join("root-stale.txt").exists());
        assert!(!dst.join("sub/sub-stale.txt").exists());
        assert!(!dst.join("stale_dir").exists());
        assert!(dst.join("keep.txt").exists());
        assert!(dst.join("sub/same.txt").exists());
        assert!(
            dst.join("sub/sock_keep").exists(),
            "--skip-specials must protect same-named destination entry via DirectoryExtraKeepNames"
        );
        assert!(dst.join("keep.log").exists());
        assert!(dst.join("sub/nested.log").exists());
        assert!(dst.join("extra_with_log/keep.log").exists());
        assert!(!dst.join("extra_with_log/remove.txt").exists());
        assert_eq!(dst_summary.rm_summary.files_removed, 4);
        assert_eq!(dst_summary.rm_summary.directories_removed, 1);
        assert_eq!(
            dst_summary.rm_summary.files_skipped, 1,
            "real-mode --delete must report exclude-protected skipped files inside pruned subtrees"
        );
        assert!(
            rec.saw_leaf_outcome("unchanged"),
            "sub/same.txt must exercise FileUnchanged manifest skipping with --delete"
        );
        assert!(rec.saw_op("DestRecvExtraKeep"));
        assert!(rec.saw_op("DestSendDone"));
    }
    // 11. --delete collect-errors: failing dir + ancestor skip pruning while healthy sibling prunes
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("bad")).unwrap();
        std::fs::create_dir_all(src.join("good")).unwrap();
        std::fs::create_dir_all(dst.join("bad")).unwrap();
        std::fs::create_dir_all(dst.join("good")).unwrap();
        std::fs::write(src.join("good/ok.txt"), b"ok").unwrap();
        // unsupported special file without --skip-specials causes delete_authorized = false on bad
        let _sock = std::os::unix::net::UnixListener::bind(src.join("bad/unsupported")).unwrap();
        std::fs::write(dst.join("root-stale.txt"), b"must-survive").unwrap();
        std::fs::write(dst.join("bad/bad-stale.txt"), b"must-survive").unwrap();
        std::fs::write(dst.join("good/good-stale.txt"), b"should-delete").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "delete_error_propagation_healthy_sibling",
            src,
            dst.clone(),
            settings,
            2,
            None,
            2011,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(
            outcome.source_result.is_err(),
            "unsupported special file without --skip-specials must fail source"
        );
        let (_, dst_summary) = outcome
            .destination_result
            .expect("destination should complete cleanly in collect-errors mode");
        assert!(!dst.join("good/good-stale.txt").exists());
        assert!(dst.join("good/ok.txt").exists());
        assert!(
            dst.join("bad/bad-stale.txt").exists(),
            "failing directory must skip pruning"
        );
        assert!(
            dst.join("root-stale.txt").exists(),
            "ancestor of failing directory must skip pruning"
        );
        assert_eq!(dst_summary.rm_summary.files_removed, 1);
        assert!(rec.saw_op("DestSendDone"));
    }
    // 12. --dry-run --delete preview: reports removals without mutating destination or following links
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        std::fs::create_dir_all(src.join("replaced_dir")).unwrap();
        std::fs::create_dir_all(src.join("link_dir")).unwrap();
        std::fs::create_dir_all(dst.join("sub")).unwrap();
        std::fs::create_dir_all(dst.join("stale_dir")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("secret.txt"), b"do-not-touch").unwrap();
        std::fs::write(src.join("keep.txt"), b"keep").unwrap();
        std::fs::write(src.join("sub/inside.txt"), b"keep").unwrap();
        std::fs::write(src.join("replaced_dir/child.txt"), b"keep").unwrap();
        std::fs::write(src.join("link_dir/child.txt"), b"keep").unwrap();
        // destination has a regular file where source has a dir, and a symlink pointing outside
        std::fs::write(dst.join("replaced_dir"), b"file-in-dst").unwrap();
        std::os::unix::fs::symlink(&outside, dst.join("link_dir")).unwrap();
        // excluded and extraneous entries
        std::fs::write(dst.join("protected.log"), b"keep").unwrap();
        std::fs::write(dst.join("root-stale.txt"), b"stale").unwrap();
        std::fs::write(dst.join("sub/sub-stale.txt"), b"stale").unwrap();
        std::fs::write(dst.join("stale_dir/orphan.txt"), b"stale").unwrap();
        let mut filter = common::filter::FilterSettings::new();
        filter.add_exclude("*.log").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        settings.filter = Some(filter);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "dry_run_delete_preview",
            src,
            dst.clone(),
            settings,
            2,
            None,
            2012,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome
            .destination_result
            .expect("dry-run delete destination should succeed");
        // disk must remain completely untouched
        assert!(dst.join("root-stale.txt").exists());
        assert!(dst.join("sub/sub-stale.txt").exists());
        assert!(dst.join("stale_dir/orphan.txt").exists());
        assert!(dst.join("protected.log").exists());
        assert!(outside.join("secret.txt").exists());
        // dry-run rm_summary reports exact would-be removals (root-stale, sub-stale, orphan + stale_dir)
        assert_eq!(dst_summary.rm_summary.files_removed, 3);
        assert_eq!(dst_summary.rm_summary.directories_removed, 1);
        assert!(rec.saw_op("DestRecvDryRunReady"));
        assert!(rec.saw_op("DestSendDone"));
    }
    // 13. --overwrite --overwrite-compare=content on a reused directory: parallel BLAKE3 hashing
    //     skips identical-content files via FileUnchanged, transfers differing same-size files,
    //     and short-circuits differing sizes, new files, and 0-byte files without hashing.
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("dir")).unwrap();
        std::fs::create_dir_all(dst.join("dir")).unwrap();
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        let payload: Vec<u8> = (0u8..251).cycle().take(130 * 1024).collect();
        let mut modified = payload.clone();
        modified[100 * 1024] ^= 0xAA;
        // same bytes + different mtime -> ContentHashRequest -> FileUnchanged
        std::fs::write(src.join("dir/same_bytes.bin"), &payload).unwrap();
        std::fs::write(dst.join("dir/same_bytes.bin"), &payload).unwrap();
        filetime::set_file_mtime(src.join("dir/same_bytes.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("dir/same_bytes.bin"), old).unwrap();
        // same size + same mtime + different bytes -> ContentHashRequest -> File transfer
        std::fs::write(src.join("dir/diff_bytes.bin"), &payload).unwrap();
        std::fs::write(dst.join("dir/diff_bytes.bin"), &modified).unwrap();
        filetime::set_file_mtime(src.join("dir/diff_bytes.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("dir/diff_bytes.bin"), new).unwrap();
        // different size -> short-circuited transfer without ContentHashRequest
        std::fs::write(src.join("dir/diff_size.bin"), b"longer-bytes").unwrap();
        std::fs::write(dst.join("dir/diff_size.bin"), b"short").unwrap();
        // new file -> transfer without ContentHashRequest
        std::fs::write(src.join("dir/new_file.bin"), b"brand-new").unwrap();
        // 0-byte file with differing mtime -> manifest-skipped FileUnchanged without hash
        std::fs::write(src.join("dir/empty.bin"), b"").unwrap();
        std::fs::write(dst.join("dir/empty.bin"), b"").unwrap();
        filetime::set_file_mtime(src.join("dir/empty.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("dir/empty.bin"), old).unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = common::filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "overwrite_content_compare_directory",
            src.clone(),
            dst.clone(),
            settings,
            2,
            None,
            2013,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome
            .destination_result
            .expect("content-compare directory destination must succeed");
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        assert_eq!(dst_summary.files_unchanged, 2);
        assert_eq!(dst_summary.files_copied, 3);
        assert_eq!(
            dst_summary.bytes_copied,
            payload.len() as u64 + b"longer-bytes".len() as u64 + b"brand-new".len() as u64
        );
        // verify wire event ordering for both hashed files
        let ready = rec.event_position(&json!({"op": "DestSendReady", "dir": "dir"}));
        let same_req = rec.event_position(&json!({
            "op": "DestRecvContentHashRequest", "file": "dir/same_bytes.bin"
        }));
        let same_resp = rec.event_position(&json!({
            "op": "DestSendContentHashResponse", "file": "dir/same_bytes.bin"
        }));
        let same_unchanged = rec.event_position(&json!({
            "op": "DestProcessLeaf", "file": "dir/same_bytes.bin", "outcome": "unchanged"
        }));
        assert!(ready < same_req && same_req < same_resp && same_resp < same_unchanged);
        let diff_req = rec.event_position(&json!({
            "op": "DestRecvContentHashRequest", "file": "dir/diff_bytes.bin"
        }));
        let diff_resp = rec.event_position(&json!({
            "op": "DestSendContentHashResponse", "file": "dir/diff_bytes.bin"
        }));
        let diff_send = rec.event_position(&json!({
            "op": "SourceSendFile", "file": "dir/diff_bytes.bin"
        }));
        assert!(ready < diff_req && diff_req < diff_resp && diff_resp < diff_send);
        // non-candidates (different size, new file, 0-byte manifest skip) must not send ContentHashRequest
        for skipped_hash in ["dir/diff_size.bin", "dir/new_file.bin", "dir/empty.bin"] {
            assert!(
                !rec.saw_event(&json!({
                    "op": "DestRecvContentHashRequest",
                    "file": skipped_hash,
                })),
                "{skipped_hash} must not issue ContentHashRequest"
            );
        }
        assert!(rec.saw_op("DestSendDone"));
    }
    // 14. --overwrite --overwrite-compare=content on a single root file whose bytes match:
    //     ContentHashRequest(is_root=true) -> ContentHashResponse -> FileUnchanged(is_root=true),
    //     with zero data streams opened.
    {
        let tmp = tempfile::tempdir()?;
        let src_file = tmp.path().join("src.bin");
        let dst_file = tmp.path().join("dst.bin");
        let payload: Vec<u8> = (0u8..199).cycle().take(130 * 1024).collect();
        std::fs::write(&src_file, &payload).unwrap();
        std::fs::write(&dst_file, &payload).unwrap();
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
        filetime::set_file_mtime(&src_file, new).unwrap();
        filetime::set_file_mtime(&dst_file, old).unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = common::filecmp::MetadataCmpSettings {
            content: true,
            ..Default::default()
        };
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "overwrite_content_compare_root_unchanged",
            src_file,
            dst_file,
            settings,
            2,
            None,
            2014,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome
            .destination_result
            .expect("root content-compare destination must succeed");
        assert_eq!(dst_summary.files_unchanged, 1);
        assert_eq!(dst_summary.files_copied, 0);
        assert_eq!(dst_summary.bytes_copied, 0);
        assert!(
            rec.received_payloads().is_empty() && !rec.saw_op("SourceSendFile"),
            "unchanged root file must not send any file header or payload over data streams"
        );
        let req = rec.event_position(&json!({
            "op": "DestRecvContentHashRequest", "file": "."
        }));
        let resp = rec.event_position(&json!({
            "op": "DestSendContentHashResponse", "file": "."
        }));
        let unchanged = rec.event_position(&json!({
            "op": "DestProcessLeaf", "file": ".", "outcome": "unchanged"
        }));
        let done = rec.event_position(&json!({"op": "DestSendDone"}));
        assert!(req < resp && resp < unchanged && unchanged < done);
    }
    Ok(())
}

struct RestoreMode {
    path: PathBuf,
    mode: u32,
}
impl Drop for RestoreMode {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(self.mode));
    }
}

#[test]
fn simulated_remote_delete_unreadable_child_dir_file_skipped_never_wipes_destination()
-> turmoil::Result {
    use std::os::unix::fs::PermissionsExt as _;
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(src.join("locked")).unwrap();
    std::fs::create_dir_all(src.join("healthy")).unwrap();
    std::fs::create_dir_all(dst.join("locked")).unwrap();
    std::fs::create_dir_all(dst.join("healthy")).unwrap();
    std::fs::write(src.join("locked/inaccessible.txt"), b"src").unwrap();
    std::fs::write(src.join("healthy/keep.txt"), b"src").unwrap();
    std::fs::write(dst.join("locked/precious.txt"), b"must-survive").unwrap();
    std::fs::write(dst.join("root-stale.txt"), b"must-survive").unwrap();
    std::fs::write(dst.join("healthy/stale.txt"), b"delete-me").unwrap();
    let restore = RestoreMode {
        path: src.join("locked"),
        mode: 0o755,
    };
    std::fs::set_permissions(src.join("locked"), std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(src.join("locked")).is_ok() {
        return Ok(());
    }
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: false,
    });
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3001)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    drop(restore);
    assert!(outcome.source_result.is_err());
    assert!(outcome.destination_result.is_ok());
    assert!(
        dst.join("locked/precious.txt").exists(),
        "unreadable child source dir (FileSkipped) must never wipe destination contents"
    );
    assert!(
        dst.join("root-stale.txt").exists(),
        "parent of skipped child dir must skip pruning"
    );
    assert!(
        !dst.join("healthy/stale.txt").exists(),
        "healthy sibling directory must still prune independently"
    );
    Ok(())
}

#[test]
fn simulated_remote_delete_unreadable_root_dir_tombstone_never_wipes_destination() -> turmoil::Result
{
    use std::os::unix::fs::PermissionsExt as _;
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(&dst).unwrap();
    std::fs::write(src.join("hidden.txt"), b"src").unwrap();
    std::fs::write(dst.join("precious.txt"), b"must-survive").unwrap();
    let restore_src = RestoreMode {
        path: src.clone(),
        mode: 0o755,
    };
    let restore_dst = RestoreMode {
        path: dst.clone(),
        mode: 0o755,
    };
    std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(&src).is_ok() {
        return Ok(());
    }
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: false,
    });
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3011)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    // restore permissions before inspecting dst (tombstone metadata applies src's 0o000 mode)
    drop(restore_src);
    drop(restore_dst);
    assert!(outcome.source_result.is_err());
    let (_, dst_summary) = outcome
        .destination_result
        .expect("destination should complete cleanly after root tombstone");
    assert_eq!(dst_summary.rm_summary.files_removed, 0);
    assert!(
        dst.join("precious.txt").exists(),
        "unreadable root source dir tombstone (delete_authorized = false) must never wipe destination"
    );
    Ok(())
}

#[test]
fn simulated_remote_delete_destination_write_error_blocks_ancestor_and_prunes_sibling()
-> turmoil::Result {
    use std::os::unix::fs::PermissionsExt as _;
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(src.join("ro")).unwrap();
    std::fs::create_dir_all(src.join("healthy")).unwrap();
    std::fs::create_dir_all(dst.join("ro")).unwrap();
    std::fs::create_dir_all(dst.join("healthy")).unwrap();
    std::fs::write(src.join("ro/new.txt"), b"cannot-write").unwrap();
    std::fs::write(src.join("healthy/keep.txt"), b"ok").unwrap();
    std::fs::write(dst.join("ro/stale.txt"), b"must-survive").unwrap();
    std::fs::write(dst.join("root-stale.txt"), b"must-survive").unwrap();
    std::fs::write(dst.join("healthy/stale.txt"), b"delete-me").unwrap();
    let restore = RestoreMode {
        path: dst.join("ro"),
        mode: 0o755,
    };
    std::fs::set_permissions(dst.join("ro"), std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(dst.join("ro/probe"))
        .is_ok()
    {
        let _ = std::fs::remove_file(dst.join("ro/probe"));
        return Ok(());
    }
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: false,
    });
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3002)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    drop(restore);
    assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
    assert!(outcome.destination_result.is_err());
    assert!(dst.join("ro/stale.txt").exists());
    assert!(dst.join("root-stale.txt").exists());
    assert!(!dst.join("healthy/stale.txt").exists());
    Ok(())
}

#[test]
fn simulated_remote_delete_partition_mid_transfer_never_prunes_incomplete_directory()
-> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    populate_sample_tree(&src, 6, 32 * 1024);
    std::fs::create_dir_all(&dst).unwrap();
    std::fs::write(dst.join("must-survive-on-partition.txt"), b"keep").unwrap();
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: false,
    });
    let health = TurmoilLinkHealth::healthy();
    let health_hook = Arc::clone(&health);
    let data_bytes = Arc::new(AtomicUsize::new(0));
    let partitioned = Arc::new(AtomicBool::new(false));
    let on_data_write: ByteHookFn = Arc::new(move |n| {
        let total = data_bytes.fetch_add(n, Ordering::AcqRel) + n;
        if total >= 24 * 1024 && !partitioned.swap(true, Ordering::AcqRel) {
            health_hook.set_impaired(true);
            turmoil::partition("source", "destination");
        }
    });
    let src_transport: Arc<dyn Transport> = TurmoilTransport::with_hooks(
        "source",
        Arc::clone(&health),
        None,
        None,
        None,
        Some(on_data_write),
    );
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3003)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        src_transport,
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(outcome.source_result.is_err());
    assert!(outcome.destination_result.is_err());
    assert!(
        dst.join("must-survive-on-partition.txt").exists(),
        "an incomplete directory interrupted by a network partition must never be pruned"
    );
    Ok(())
}

#[test]
fn simulated_remote_delete_excluded_removes_excluded_entries_and_subdirs() -> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(dst.join("extra_dir")).unwrap();
    std::fs::write(src.join("keep.txt"), b"keep").unwrap();
    std::fs::write(dst.join("ignored.log"), b"remove-me").unwrap();
    std::fs::write(dst.join("extra_dir/nested.log"), b"remove-me").unwrap();
    let mut filter = common::filter::FilterSettings::new();
    filter.add_exclude("*.log").unwrap();
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.filter = Some(filter);
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: true,
    });
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3004)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
    let (_, dst_summary) = outcome
        .destination_result
        .expect("destination should succeed");
    assert!(!dst.join("ignored.log").exists());
    assert!(!dst.join("extra_dir").exists());
    assert!(dst.join("keep.txt").exists());
    assert_eq!(dst_summary.rm_summary.files_removed, 2);
    assert_eq!(dst_summary.rm_summary.directories_removed, 1);
    Ok(())
}

#[test]
fn simulated_remote_delete_dry_run_skips_pruning_on_source_error_and_propagates_to_root()
-> turmoil::Result {
    let tmp = tempfile::tempdir()?;
    let src = tmp.path().join("src");
    let dst = tmp.path().join("dst");
    std::fs::create_dir_all(src.join("bad")).unwrap();
    std::fs::create_dir_all(src.join("good")).unwrap();
    std::fs::create_dir_all(dst.join("bad")).unwrap();
    std::fs::create_dir_all(dst.join("good")).unwrap();
    std::fs::write(src.join("good/keep.txt"), b"keep").unwrap();
    let _sock = std::os::unix::net::UnixListener::bind(src.join("bad/unsupported")).unwrap();
    std::fs::write(dst.join("root-stale.txt"), b"skipped").unwrap();
    std::fs::write(dst.join("bad/bad-stale.txt"), b"skipped").unwrap();
    std::fs::write(dst.join("good/good-stale.txt"), b"would-delete").unwrap();
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.dry_run = Some(common::config::DryRunMode::Brief);
    settings.delete = Some(common::copy::DeleteSettings {
        delete_excluded: false,
    });
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(3005)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst.clone(),
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )?;
    assert!(outcome.source_result.is_err());
    let (_, dst_summary) = outcome
        .destination_result
        .expect("dry-run destination should complete in collect-errors mode");
    // only good/good-stale.txt should be previewed for deletion; bad and root must skip
    assert_eq!(dst_summary.rm_summary.files_removed, 1);
    assert_eq!(dst_summary.rm_summary.directories_removed, 0);
    assert!(dst.join("good/good-stale.txt").exists());
    Ok(())
}

#[test]
fn simulated_remote_delete_include_filter_and_empty_traversal_dir() -> turmoil::Result {
    for (dry_run, delete_excluded, seed) in [
        (true, false, 3020),
        (false, false, 3021),
        (false, true, 3022),
    ] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("empty_trav")).unwrap();
        std::fs::create_dir_all(src.join("matched")).unwrap();
        std::fs::create_dir_all(dst.join("matched/extra_dir")).unwrap();
        // empty_trav only has a non-matching .txt file -> fresh traversal-only dir cleaned up
        std::fs::write(src.join("empty_trav/skip.txt"), b"skip").unwrap();
        std::fs::write(src.join("matched/keep.rs"), b"fn keep() {}").unwrap();
        std::fs::write(dst.join("matched/old.rs"), b"fn old() {}").unwrap();
        std::fs::write(dst.join("matched/notes.txt"), b"excluded-by-default").unwrap();
        std::fs::write(
            dst.join("matched/extra_dir/excluded.txt"),
            b"excluded-in-dir",
        )
        .unwrap();
        std::fs::write(dst.join("matched/extra_dir/old_sub.rs"), b"fn sub() {}").unwrap();
        let mut filter = common::filter::FilterSettings::new();
        filter.add_include("*.rs").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.dry_run = dry_run.then_some(common::config::DryRunMode::Brief);
        settings.filter = Some(filter);
        settings.delete = Some(common::copy::DeleteSettings { delete_excluded });
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(seed)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src,
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            2,
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome
            .destination_result
            .expect("destination should succeed");
        if dry_run {
            assert!(dst.join("matched/old.rs").exists());
            assert!(dst.join("matched/notes.txt").exists());
            assert!(dst.join("matched/extra_dir/excluded.txt").exists());
            assert!(dst.join("matched/extra_dir/old_sub.rs").exists());
            assert!(!dst.join("empty_trav").exists());
            assert_eq!(dst_summary.rm_summary.files_removed, 2);
            assert_eq!(dst_summary.rm_summary.files_skipped, 1);
        } else if !delete_excluded {
            assert!(
                !dst.join("empty_trav").exists(),
                "empty fresh traversal-only dir must be removed"
            );
            assert!(dst.join("matched/keep.rs").exists());
            assert!(!dst.join("matched/old.rs").exists());
            assert!(!dst.join("matched/extra_dir/old_sub.rs").exists());
            assert!(
                dst.join("matched/notes.txt").exists(),
                "ExcludedByDefault file must be protected without --delete-excluded"
            );
            assert!(
                dst.join("matched/extra_dir/excluded.txt").exists(),
                "ExcludedByDefault file inside extraneous dir must be protected"
            );
            assert_eq!(dst_summary.rm_summary.files_removed, 2);
            assert_eq!(dst_summary.rm_summary.files_skipped, 1);
        } else {
            assert!(!dst.join("empty_trav").exists());
            assert!(dst.join("matched/keep.rs").exists());
            assert!(!dst.join("matched/old.rs").exists());
            assert!(!dst.join("matched/extra_dir").exists());
            assert!(
                !dst.join("matched/notes.txt").exists(),
                "--delete-excluded must remove ExcludedByDefault destination files"
            );
            assert_eq!(dst_summary.rm_summary.files_removed, 4);
            assert_eq!(dst_summary.rm_summary.directories_removed, 1);
            assert_eq!(dst_summary.rm_summary.files_skipped, 0);
        }
    }
    Ok(())
}

#[test]
fn simulated_remote_delete_fail_early_real_and_dry_run() -> turmoil::Result {
    for (dry_run, seed) in [(false, 3030), (true, 3031)] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("bad")).unwrap();
        std::fs::create_dir_all(dst.join("bad")).unwrap();
        let _sock = std::os::unix::net::UnixListener::bind(src.join("bad/unsupported")).unwrap();
        std::fs::write(dst.join("root-stale.txt"), b"must-survive").unwrap();
        std::fs::write(dst.join("bad/bad-stale.txt"), b"must-survive").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.fail_early = true;
        settings.dry_run = dry_run.then_some(common::config::DryRunMode::Brief);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(seed)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src,
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            2,
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(
            outcome.source_result.is_err(),
            "fail_early (dry_run={dry_run}) must fail source"
        );
        assert!(
            outcome.destination_result.is_err(),
            "fail_early (dry_run={dry_run}) source abort must fail destination without hanging"
        );
        assert!(dst.join("root-stale.txt").exists());
        assert!(dst.join("bad/bad-stale.txt").exists());
    }
    Ok(())
}

fn run_plaintext_direct_pair(
    src: PathBuf,
    dst: PathBuf,
    settings: common::copy::Settings,
    seed: u64,
) -> turmoil::Result<SimCopyOutcome> {
    let health = TurmoilLinkHealth::healthy();
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(seed)
        .build();
    run_simulated_pair(
        sim,
        src,
        dst,
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        TurmoilTransport::direct("destination", health),
        EndpointHooks::default(),
    )
}

#[test]
fn simulated_remote_delete_dry_run_skip_specials_and_unreadable_dst_dir() -> turmoil::Result {
    use std::os::unix::fs::PermissionsExt as _;
    // 1. --dry-run --delete --skip-specials protects same-named destination entry from preview
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(&dst).unwrap();
        let _sock = std::os::unix::net::UnixListener::bind(src.join("sock_keep")).unwrap();
        std::fs::write(dst.join("sock_keep"), b"keep-special").unwrap();
        std::fs::write(dst.join("stale.txt"), b"would-delete").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.skip_specials = true;
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let outcome = run_plaintext_direct_pair(src, dst, settings, 3040)?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.expect("dry-run should succeed");
        assert_eq!(
            dst_summary.rm_summary.files_removed, 1,
            "only stale.txt should be previewed; sock_keep must be protected by --skip-specials"
        );
    }
    // 2. --dry-run --delete with unreadable destination subdir (collect-errors and fail-early)
    for (fail_early, seed) in [(false, 3041), (true, 3042)] {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(src.join("locked_dst")).unwrap();
        std::fs::create_dir_all(src.join("healthy")).unwrap();
        std::fs::create_dir_all(dst.join("locked_dst")).unwrap();
        std::fs::create_dir_all(dst.join("healthy")).unwrap();
        std::fs::write(src.join("healthy/keep.txt"), b"ok").unwrap();
        std::fs::write(dst.join("root-stale.txt"), b"blocked-by-child-err").unwrap();
        std::fs::write(dst.join("healthy/stale.txt"), b"would-delete").unwrap();
        let restore = RestoreMode {
            path: dst.join("locked_dst"),
            mode: 0o755,
        };
        std::fs::set_permissions(
            dst.join("locked_dst"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        if std::fs::read_dir(dst.join("locked_dst")).is_ok() {
            return Ok(());
        }
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.fail_early = fail_early;
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let outcome = run_plaintext_direct_pair(src, dst, settings, seed)?;
        drop(restore);
        let dst_err = outcome
            .destination_result
            .expect_err("unreadable dst dir must fail dry-run destination");
        if !fail_early {
            assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
            let copy_err = dst_err
                .downcast::<common::copy::Error>()
                .expect("destination error should carry summary");
            // healthy/stale.txt still previewed, while root-stale.txt was blocked by locked_dst error
            assert_eq!(copy_err.summary.rm_summary.files_removed, 1);
        }
    }
    Ok(())
}

#[test]
fn simulated_remote_delete_root_file_real_and_dry_run() -> turmoil::Result {
    for (dry_run, seed) in [(true, 3050), (false, 3051)] {
        let tmp = tempfile::tempdir()?;
        let src_file = tmp.path().join("src.txt");
        let dst_parent = tmp.path().join("dst_parent");
        std::fs::create_dir_all(&dst_parent).unwrap();
        let dst_file = dst_parent.join("target.txt");
        let sibling = dst_parent.join("sibling.txt");
        std::fs::write(&src_file, b"new-root-file-updated").unwrap();
        std::fs::write(&dst_file, b"old-root-file").unwrap();
        std::fs::write(&sibling, b"sibling-untouched").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.dry_run = dry_run.then_some(common::config::DryRunMode::Brief);
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(seed)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src_file,
            dst_file.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            2,
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert!(
            sibling.exists(),
            "root file --delete (dry_run={dry_run}) must never prune siblings in destination parent"
        );
        if dry_run {
            assert_eq!(std::fs::read(&dst_file).unwrap(), b"old-root-file");
        } else {
            assert_eq!(std::fs::read(&dst_file).unwrap(), b"new-root-file-updated");
        }
    }
    Ok(())
}

fn encode_test_file_header(
    dst: &str,
    size: u64,
    payload_mode: remote::protocol::FilePayloadMode,
) -> Vec<u8> {
    use futures::FutureExt as _;
    use remote::protocol::{File, Metadata, WireAcls};
    let mut out = Vec::new();
    let header = File {
        src: PathBuf::from(dst),
        dst: PathBuf::from(dst),
        size,
        metadata: Metadata {
            mode: 0o644,
            uid: 0,
            gid: 0,
            atime: 0,
            mtime: 0,
            atime_nsec: 0,
            mtime_nsec: 0,
            acls: WireAcls::Unknown,
        },
        is_root: false,
        payload_mode,
    };
    SendStream::new(&mut out)
        .send_control_message(&header)
        .now_or_never()
        .expect("in-memory encode")
        .unwrap();
    out
}

fn encode_test_sparse_extent(offset: u64, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(remote::streams::SPARSE_EXTENT_HEADER_LEN + data.len());
    out.extend_from_slice(&offset.to_le_bytes());
    out.extend_from_slice(&(data.len() as u64).to_le_bytes());
    out.extend_from_slice(data);
    out
}

#[test]
fn tla_data_stream_decoder_handles_sparse_extents_and_short_data() {
    use remote::protocol::FilePayloadMode;
    use remote::streams::SPARSE_EXTENT_HEADER_LEN;
    // 1. all-hole SparseExtents + multi-extent SparseExtents + nonempty Raw fed byte-by-byte
    let mut wire = Vec::new();
    wire.extend_from_slice(&encode_test_file_header(
        "all_hole.bin",
        8 * 1024 * 1024,
        FilePayloadMode::SparseExtents,
    ));
    wire.extend_from_slice(&[0u8; SPARSE_EXTENT_HEADER_LEN]);
    wire.extend_from_slice(&encode_test_file_header(
        "sparse.bin",
        8 * 1024 * 1024,
        FilePayloadMode::SparseExtents,
    ));
    wire.extend_from_slice(&encode_test_sparse_extent(0, b"HEAD"));
    wire.extend_from_slice(&encode_test_sparse_extent(4 * 1024 * 1024, b"TAIL"));
    wire.extend_from_slice(&[0u8; SPARSE_EXTENT_HEADER_LEN]);
    wire.extend_from_slice(&encode_test_file_header(
        "dense.bin",
        9,
        FilePayloadMode::Raw,
    ));
    wire.extend_from_slice(b"raw-bytes");
    let mut decoder = tla_trace::DataStreamDecoder::default();
    let mut events = Vec::new();
    for byte in &wire {
        events.extend(decoder.push(std::slice::from_ref(byte)));
    }
    assert_eq!(decoder.on_eof(), None);
    assert_eq!(
        events,
        vec![
            tla_trace::DataWireEvent::FileHeader {
                dst: PathBuf::from("all_hole.bin"),
                is_root: false,
                payload_mode: FilePayloadMode::SparseExtents,
            },
            tla_trace::DataWireEvent::FileComplete {
                dst: PathBuf::from("all_hole.bin"),
                is_root: false,
            },
            tla_trace::DataWireEvent::FileHeader {
                dst: PathBuf::from("sparse.bin"),
                is_root: false,
                payload_mode: FilePayloadMode::SparseExtents,
            },
            tla_trace::DataWireEvent::FileComplete {
                dst: PathBuf::from("sparse.bin"),
                is_root: false,
            },
            tla_trace::DataWireEvent::FileHeader {
                dst: PathBuf::from("dense.bin"),
                is_root: false,
                payload_mode: FilePayloadMode::Raw,
            },
            tla_trace::DataWireEvent::FileComplete {
                dst: PathBuf::from("dense.bin"),
                is_root: false,
            },
        ]
    );
    // 2. EOF before sparse terminator or mid-extent reports ShortData
    let header_only = encode_test_file_header("trunc.bin", 1024, FilePayloadMode::SparseExtents);
    let mut partial_header = header_only.clone();
    partial_header.extend_from_slice(&[0u8; 7]);
    let mut mid_extent = header_only.clone();
    mid_extent.extend_from_slice(&0u64.to_le_bytes());
    mid_extent.extend_from_slice(&10u64.to_le_bytes());
    mid_extent.extend_from_slice(b"1234");
    for truncated in [header_only, partial_header, mid_extent] {
        let mut decoder = tla_trace::DataStreamDecoder::default();
        let events = decoder.push(&truncated);
        assert_eq!(
            events,
            vec![tla_trace::DataWireEvent::FileHeader {
                dst: PathBuf::from("trunc.bin"),
                is_root: false,
                payload_mode: FilePayloadMode::SparseExtents,
            }]
        );
        assert_eq!(
            decoder.on_eof(),
            Some(tla_trace::DataWireEvent::ShortData {
                dst: PathBuf::from("trunc.bin"),
                is_root: false,
            })
        );
    }
}

#[test]
fn simulated_tla_disconnect_with_unanswered_content_hash() -> turmoil::Result {
    use futures::FutureExt as _;
    const FIXTURE: &str = "RCP_TLA_HASH_DISCONNECT_FIXTURE";
    let Some(fixture) = std::env::var_os(FIXTURE) else {
        // the destination metadata throttle is process-wide
        let tmp = tempfile::tempdir()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "simulated_tla_disconnect_with_unanswered_content_hash",
                "--nocapture",
            ])
            .env(FIXTURE, tmp.path())
            .status()?;
        assert!(
            status.success(),
            "isolated hash disconnect test failed: {status}"
        );
        // the child creates the file, so this also catches an empty --exact selection
        assert_eq!(std::fs::read(tmp.path().join("dst"))?, b"target");
        return Ok(());
    };
    let root = Path::new(&fixture);
    let src = root.join("src");
    let dst = root.join("dst");
    std::fs::write(&src, b"source")?;
    std::fs::write(&dst, b"target")?;
    let mut settings = default_copy_settings();
    settings.overwrite = true;
    settings.overwrite_compare = common::filecmp::MetadataCmpSettings {
        content: true,
        ..Default::default()
    };
    // the hash worker needs Stat to open the destination file. Keep its reply pending while
    // leaving the real control writer available to expose an incorrect DestinationDone.
    let stat = throttle::Resource::meta(throttle::Side::Destination, throttle::MetadataOp::Stat);
    throttle::set_max_ops_in_flight(stat, 1);
    let _held_stat = throttle::ops_in_flight_permit(stat)
        .now_or_never()
        .expect("free destination Stat slot");
    let health = TurmoilLinkHealth::healthy();
    let (rec, dst_transport, hooks) =
        traced_transfer_endpoints(&dst, &settings, None, Arc::clone(&health));
    let cut = Arc::clone(&health);
    rec.on_next_hash_request(move || {
        cut.set_impaired(true);
        turmoil::partition("source", "destination");
    });
    let sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_mins(1))
        .rng_seed(4105)
        .build();
    let outcome = run_simulated_pair(
        sim,
        src,
        dst,
        settings,
        common::preserve::preserve_none(),
        default_tcp_config(10, 3),
        2,
        SecurityMode::Plaintext,
        TurmoilTransport::direct("source", Arc::clone(&health)),
        dst_transport,
        hooks,
    )?;
    assert!(health.impaired.load(Ordering::Acquire), "link stayed up");
    assert!(rec.saw_event(&json!({"op": "DestRecvContentHashRequest", "file": "."})));
    assert!(
        !rec.saw_op("DestSendContentHashResponse"),
        "destination sent the hash reply during the partition"
    );
    assert!(
        !rec.saw_op("DestSendDone"),
        "destination reported completion with a hash request outstanding"
    );
    assert!(
        outcome.source_result.is_err(),
        "{:?}",
        outcome.source_result
    );
    assert!(
        outcome.destination_result.is_err(),
        "{:?}",
        outcome.destination_result
    );
    rec.write_if_enabled("disconnect_with_unanswered_content_hash");
    Ok(())
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "sequential suite of 8 content-compare overwrite edge cases under one named test"
)]
fn simulated_overwrite_content_compare_edge_cases() -> turmoil::Result {
    use std::os::unix::fs::PermissionsExt as _;
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    let new = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    let content_only = common::filecmp::MetadataCmpSettings {
        content: true,
        ..Default::default()
    };
    // 1. single root file with same size & mtime but differing bytes -> transferred and replaced
    {
        let tmp = tempfile::tempdir()?;
        let src_file = tmp.path().join("src.bin");
        let dst_file = tmp.path().join("dst.bin");
        std::fs::write(&src_file, b"new-content").unwrap();
        std::fs::write(&dst_file, b"old-content").unwrap();
        filetime::set_file_mtime(&src_file, new).unwrap();
        filetime::set_file_mtime(&dst_file, new).unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = content_only;
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(4101)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src_file,
            dst_file.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            2,
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(dst_summary.files_copied, 1);
        assert_eq!(dst_summary.files_unchanged, 0);
        assert_eq!(std::fs::read(&dst_file).unwrap(), b"new-content");
    }
    // 2. single root file with --overwrite-filter=newer and mode 0000 strictly newer dst -> Skip
    {
        let tmp = tempfile::tempdir()?;
        let src_file = tmp.path().join("src.bin");
        let dst_file = tmp.path().join("dst.bin");
        std::fs::write(&src_file, b"older-src").unwrap();
        std::fs::write(&dst_file, b"newer-dst").unwrap();
        filetime::set_file_mtime(&src_file, old).unwrap();
        filetime::set_file_mtime(&dst_file, new).unwrap();
        let restore = RestoreMode {
            path: dst_file.clone(),
            mode: 0o644,
        };
        // SAFETY: `libc::geteuid` has no preconditions and is always safe to call.
        let is_non_root = unsafe { libc::geteuid() } != 0;
        if is_non_root {
            std::fs::set_permissions(&dst_file, std::fs::Permissions::from_mode(0o000)).unwrap();
        }
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_filter = Some(common::copy::OverwriteFilter::Newer);
        settings.overwrite_compare = content_only;
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "content_root_newer_skip",
            src_file,
            dst_file.clone(),
            settings,
            2,
            None,
            4102,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        drop(restore);
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(dst_summary.files_unchanged, 1);
        assert_eq!(dst_summary.files_copied, 0);
        assert!(
            rec.received_payloads().is_empty() && !rec.saw_op("SourceSendFile"),
            "newer-skipped root file must not send any file header or payload over data streams"
        );
        assert_eq!(std::fs::read(&dst_file).unwrap(), b"newer-dst");
    }
    // 3. incomplete manifest (overwrite_manifest_max_entries = 0) + mode 0000 dst without newer +
    //    --delete + --max-files-in-flight=1 --max-connections=1 (deadlock stress test)
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&dst).unwrap();
        let payload = vec![0x42u8; 96 * 1024];
        let mut modified = payload.clone();
        modified[50 * 1024] ^= 0xff;
        std::fs::write(src.join("same.bin"), &payload).unwrap();
        std::fs::write(dst.join("same.bin"), &payload).unwrap();
        filetime::set_file_mtime(src.join("same.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("same.bin"), old).unwrap();
        std::fs::write(src.join("diff.bin"), &payload).unwrap();
        std::fs::write(dst.join("diff.bin"), &modified).unwrap();
        std::fs::write(src.join("empty.bin"), b"").unwrap();
        std::fs::write(dst.join("empty.bin"), b"").unwrap();
        std::fs::write(dst.join("stale.bin"), b"delete-me").unwrap();
        // mode 0000 unreadable dst without newer -> destination replies Mismatch -> replaced
        // SAFETY: `libc::geteuid` has no preconditions and is always safe to call.
        let has_unreadable = unsafe { libc::geteuid() } != 0;
        let restore_unreadable = has_unreadable.then(|| {
            std::fs::write(src.join("unreadable.bin"), b"replacement").unwrap();
            std::fs::write(dst.join("unreadable.bin"), b"replacement").unwrap();
            std::fs::set_permissions(
                dst.join("unreadable.bin"),
                std::fs::Permissions::from_mode(0o000),
            )
            .unwrap();
            RestoreMode {
                path: dst.join("unreadable.bin"),
                mode: 0o644,
            }
        });
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = content_only;
        settings.delete = Some(common::copy::DeleteSettings {
            delete_excluded: false,
        });
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(4103)
            .build();
        let outcome = run_simulated_pair(
            sim,
            src.clone(),
            dst.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            1, // single data connection to exercise permit ordering
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks {
                manifest_cap: Some(0),
                max_files_in_flight: Some(1),
                ..EndpointHooks::default()
            },
        )?;
        drop(restore_unreadable);
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(snapshot_tree(&dst), snapshot_tree(&src));
        assert!(!dst.join("stale.bin").exists());
        assert_eq!(
            dst_summary.rm_summary.files_removed,
            1 + usize::from(has_unreadable) + 1
        );
        assert_eq!(dst_summary.files_unchanged, 2);
        assert_eq!(dst_summary.files_copied, 1 + usize::from(has_unreadable));
    }
    // 4. combined mode,content short-circuits mode mismatch via manifest without hashing
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&dst).unwrap();
        std::fs::write(src.join("mode.bin"), b"same-bytes").unwrap();
        std::fs::write(dst.join("mode.bin"), b"same-bytes").unwrap();
        std::fs::set_permissions(src.join("mode.bin"), std::fs::Permissions::from_mode(0o644))
            .unwrap();
        std::fs::set_permissions(dst.join("mode.bin"), std::fs::Permissions::from_mode(0o600))
            .unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = common::filecmp::MetadataCmpSettings {
            mode: true,
            content: true,
            ..Default::default()
        };
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "content_mode_mismatch_skips_hash",
            src,
            dst,
            settings,
            2,
            None,
            4104,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(dst_summary.files_copied, 1);
        assert!(
            !rec.saw_op("DestRecvContentHashRequest"),
            "mode mismatch in manifest must bypass ContentHashRequest"
        );
    }
    // 5. --dry-run --overwrite --overwrite-compare=content emits no ContentHashRequest and leaves dst untouched
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&dst).unwrap();
        std::fs::write(src.join("a.bin"), b"source-bytes").unwrap();
        std::fs::write(dst.join("a.bin"), b"destin-bytes").unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = content_only;
        settings.dry_run = Some(common::config::DryRunMode::Brief);
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "content_dry_run_preview",
            src,
            dst.clone(),
            settings,
            2,
            None,
            4106,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        assert!(
            outcome.destination_result.is_ok(),
            "{:?}",
            outcome.destination_result
        );
        assert!(
            !rec.saw_op("DestRecvContentHashRequest"),
            "dry-run must not send ContentHashRequest"
        );
        assert_eq!(std::fs::read(dst.join("a.bin")).unwrap(), b"destin-bytes");
    }
    // 6. -L (--dereference) with --overwrite --overwrite-compare=content hashes target bytes via FileRead::Path
    {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        let targets = tmp.path().join("targets");
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&dst).unwrap();
        std::fs::create_dir(&targets).unwrap();
        let payload: Vec<u8> = (0u8..251).cycle().take(96 * 1024).collect();
        let mut modified = payload.clone();
        modified[40 * 1024] ^= 0x55;
        std::fs::write(targets.join("same_target.bin"), &payload).unwrap();
        std::fs::write(targets.join("diff_target.bin"), &payload).unwrap();
        std::os::unix::fs::symlink(targets.join("same_target.bin"), src.join("same.bin")).unwrap();
        std::os::unix::fs::symlink(targets.join("diff_target.bin"), src.join("diff.bin")).unwrap();
        std::fs::write(dst.join("same.bin"), &payload).unwrap();
        std::fs::write(dst.join("diff.bin"), &modified).unwrap();
        filetime::set_file_mtime(targets.join("same_target.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("same.bin"), old).unwrap();
        filetime::set_file_mtime(targets.join("diff_target.bin"), new).unwrap();
        filetime::set_file_mtime(dst.join("diff.bin"), new).unwrap();
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.dereference = true;
        settings.overwrite_compare = content_only;
        let health = TurmoilLinkHealth::healthy();
        let (outcome, rec) = run_traced_transfer_case(
            "content_dereference",
            src,
            dst.clone(),
            settings,
            2,
            None,
            4107,
            Arc::clone(&health),
            TurmoilTransport::direct("source", health),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(dst_summary.files_unchanged, 1);
        assert_eq!(dst_summary.files_copied, 1);
        assert_eq!(std::fs::read(dst.join("diff.bin")).unwrap(), payload);
        assert!(rec.saw_event(&json!({
            "op": "DestRecvContentHashRequest",
            "file": "same.bin",
        })));
        assert!(rec.saw_event(&json!({
            "op": "DestRecvContentHashRequest",
            "file": "diff.bin",
        })));
    }
    // 7. unreadable source file inside check_remote_content: collect-errors emits FileSkipped and
    //    copies healthy sibling; root unreadable source file fails fatally without hanging
    // SAFETY: `libc::geteuid` has no preconditions and is always safe to call.
    let is_non_root = unsafe { libc::geteuid() } != 0;
    if is_non_root {
        let tmp = tempfile::tempdir()?;
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir(&src).unwrap();
        std::fs::create_dir(&dst).unwrap();
        std::fs::write(src.join("locked.bin"), b"secret").unwrap();
        std::fs::write(dst.join("locked.bin"), b"secret").unwrap();
        std::fs::write(src.join("good.bin"), b"good-new").unwrap();
        std::fs::write(dst.join("good.bin"), b"good-old").unwrap();
        let _restore = RestoreMode {
            path: src.join("locked.bin"),
            mode: 0o644,
        };
        std::fs::set_permissions(
            src.join("locked.bin"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        if std::fs::File::open(src.join("locked.bin")).is_err() {
            let mut settings = default_copy_settings();
            settings.overwrite = true;
            settings.overwrite_compare = content_only;
            let health = TurmoilLinkHealth::healthy();
            let (outcome, rec) = run_traced_transfer_case(
                "content_unreadable_source_collect_errors",
                src.clone(),
                dst.clone(),
                settings.clone(),
                2,
                None,
                4108,
                Arc::clone(&health),
                TurmoilTransport::direct("source", health),
            )?;
            assert!(outcome.source_result.is_err());
            assert!(
                outcome.destination_result.is_ok(),
                "{:?}",
                outcome.destination_result
            );
            assert_eq!(std::fs::read(dst.join("good.bin")).unwrap(), b"good-new");
            assert!(rec.saw_event(&json!({
                "op": "DestProcessLeaf",
                "file": "locked.bin",
                "outcome": "skipped",
            })));
            // root unreadable file fails both endpoints
            let health_root = TurmoilLinkHealth::healthy();
            let sim_root = turmoil::Builder::new()
                .simulation_duration(Duration::from_mins(1))
                .rng_seed(4109)
                .build();
            let root_outcome = run_simulated_pair(
                sim_root,
                src.join("locked.bin"),
                dst.join("locked.bin"),
                settings,
                common::preserve::preserve_none(),
                default_tcp_config(10, 3),
                2,
                SecurityMode::Plaintext,
                TurmoilTransport::direct("source", Arc::clone(&health_root)),
                TurmoilTransport::direct("destination", health_root),
                EndpointHooks::default(),
            )?;
            assert!(root_outcome.source_result.is_err());
            assert!(root_outcome.destination_result.is_err());
        }
    }
    // 8. root file when destination is missing or is a directory -> Mismatch -> transfer & replace
    for dst_is_dir in [false, true] {
        let tmp = tempfile::tempdir()?;
        let src_file = tmp.path().join("src.bin");
        let dst_file = tmp.path().join("dst.bin");
        std::fs::write(&src_file, b"root-payload").unwrap();
        if dst_is_dir {
            std::fs::create_dir(&dst_file).unwrap();
            std::fs::write(dst_file.join("nested.txt"), b"old").unwrap();
        }
        let mut settings = default_copy_settings();
        settings.overwrite = true;
        settings.overwrite_compare = content_only;
        let health = TurmoilLinkHealth::healthy();
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_mins(1))
            .rng_seed(if dst_is_dir { 4111 } else { 4110 })
            .build();
        let outcome = run_simulated_pair(
            sim,
            src_file,
            dst_file.clone(),
            settings,
            common::preserve::preserve_none(),
            default_tcp_config(10, 3),
            2,
            SecurityMode::Plaintext,
            TurmoilTransport::direct("source", Arc::clone(&health)),
            TurmoilTransport::direct("destination", health),
            EndpointHooks::default(),
        )?;
        assert!(outcome.source_result.is_ok(), "{:?}", outcome.source_result);
        let (_, dst_summary) = outcome.destination_result.unwrap();
        assert_eq!(dst_summary.files_copied, 1);
        assert_eq!(dst_summary.files_unchanged, 0);
        assert_eq!(std::fs::read(&dst_file).unwrap(), b"root-payload");
    }
    Ok(())
}
