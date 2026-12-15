//! OpenSSH multiplexing port forwarding (`-L`/`-R`) and SSH config resolution for SSH data transport.
//!
//! Talks directly to an existing OpenSSH `ControlMaster` Unix domain socket using the OpenSSH
//! multiplex protocol v4 (`MUX_C_OPEN_FWD` / `MUX_C_CLOSE_FWD`), supporting both local (`-L`) and
//! dynamically-allocated remote (`-R 127.0.0.1:0:...` returning `MUX_S_REMOTE_PORT`) port forwards
//! without spawning extra subprocesses. A shared master lends its primary forwards to one tunnel
//! set at a time. Cancellation closes acknowledged listeners on a fresh mux connection. An OPEN
//! whose reply is outstanding gets its CLOSE on the original connection, so OpenSSH processes it
//! after recording the allocated port. The cleanup scope retains the lease through rollback. If
//! OpenSSH never confirms closure, the master can still run commands, but forwarding on it ends.

use anyhow::Context as _;
use futures::StreamExt as _;
use tokio::io::AsyncWriteExt as _;

const SSHMUX_VER: u32 = 4;
const MUX_MSG_HELLO: u32 = 0x0000_0001;
const MUX_C_OPEN_FWD: u32 = 0x1000_0006;
const MUX_C_CLOSE_FWD: u32 = 0x1000_0007;
const MUX_S_OK: u32 = 0x8000_0001;
const MUX_S_PERMISSION_DENIED: u32 = 0x8000_0002;
const MUX_S_FAILURE: u32 = 0x8000_0003;
const MUX_S_REMOTE_PORT: u32 = 0x8000_0007;
const MUX_FWD_LOCAL: u32 = 1;
const MUX_FWD_REMOTE: u32 = 2;
const MAX_MUX_PACKET_LEN: usize = 256 * 1024;
const LOCAL_PORT_BIND_ATTEMPTS: usize = 16;
const PRIMARY_FORWARD_CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);
// optional parallel tunnels (2..=K) only optimize throughput once tunnel #1 is ready; cap how long
// one stalled or rate-limited extra tunnel can delay copy startup. Bound concurrent `ssh -M -N`
// opens below stock sshd's default `MaxStartups` threshold (10), and separately cap concurrent
// mux/peer-identity probes so peak transient probe descriptors (5 FDs each) stay <= 20, well
// within SUPPORT_DESCRIPTORS (32).
const EXTRA_TUNNEL_MAX_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
const EXTRA_TUNNEL_OPEN_CONCURRENCY: usize = 8;
const EXTRA_TUNNEL_MUX_CONCURRENCY: usize = 4;

/// Address family configured for an SSH host in `~/.ssh/config` (`AddressFamily`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SshAddressFamily {
    /// Allow either IPv4 or IPv6 (`AddressFamily any`).
    #[default]
    Any,
    /// Restrict to IPv4 only (`AddressFamily inet`).
    Inet,
    /// Restrict to IPv6 only (`AddressFamily inet6`).
    Inet6,
}

impl SshAddressFamily {
    /// Preferred loopback address for OpenSSH `-L` / `-R` forwarding under this address family.
    #[must_use]
    pub const fn loopback_ip(self) -> std::net::IpAddr {
        match self {
            Self::Inet6 => std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
            Self::Any | Self::Inet => std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        }
    }

    /// Alternate literal loopback address to try once if the preferred listener address fails.
    ///
    /// Local (`-L`) listeners are opened by the local `ssh` client and strictly honor its
    /// configured `AddressFamily` (only `any` falls back from `127.0.0.1` to `::1`). Remote (`-R`)
    /// listeners are opened by the remote `sshd` server, so if the server rejects the preferred
    /// ingress loopback (for example due to `PermitListen 127.0.0.1:*` on an IPv6 session or
    /// `PermitListen [::1]:*` on an IPv4 session), we try the other literal loopback once.
    #[must_use]
    const fn fallback_loopback_ip_for(
        self,
        direction: ForwardDirection,
    ) -> Option<std::net::IpAddr> {
        match (direction, self) {
            (ForwardDirection::Local, Self::Any)
            | (ForwardDirection::Remote, Self::Any | Self::Inet) => {
                Some(std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST))
            }
            (ForwardDirection::Local, Self::Inet | Self::Inet6) => None,
            (ForwardDirection::Remote, Self::Inet6) => {
                Some(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
            }
        }
    }
}

/// Direction of an OpenSSH TCP port forward.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForwardDirection {
    /// Local port forward (`ssh -L <loopback>:<local_port>:<target>`): listens on the SSH client
    /// host and forwards connections through SSH to `target` on the SSH server host.
    Local,
    /// Remote port forward (`ssh -R <loopback>:0:<target>`): asks the SSH server to allocate a
    /// loopback port and forwards connections from the SSH server host back to `target` on the
    /// SSH client host.
    Remote,
}

impl ForwardDirection {
    const fn mux_fwd_type(self) -> u32 {
        match self {
            Self::Local => MUX_FWD_LOCAL,
            Self::Remote => MUX_FWD_REMOTE,
        }
    }
}

/// Effective `StrictHostKeyChecking` mode reported by `ssh -G`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SshStrictHostKeyChecking {
    /// `ask` (OpenSSH's interactive default when unset; fails non-interactively under
    /// `BatchMode=yes`, so `rcp` upgrades non-agent-forwarded sessions to TOFU `accept-new`).
    Ask,
    /// `yes` / `true` (strictly require an existing matching `known_hosts` entry).
    Yes,
    /// `accept-new` (TOFU: accept unseen host keys, reject changed keys).
    AcceptNew,
    /// `no` / `off` / `false` (user explicitly disabled host-key checking in `~/.ssh/config`).
    No,
    /// Missing or unrecognized value (fail safe by omitting `-o StrictHostKeyChecking=...`).
    #[default]
    Unknown,
}

/// Effective SSH connection settings resolved locally via `ssh -G`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSshConfig {
    /// Original host operand passed to `ssh -G` (needed to detect alias-dependent proxy tokens
    /// such as `%n`, `%k`, or `%C` that `ssh -G` leaves unexpanded).
    pub original_host: String,
    /// Effective `(user, host, port)` suitable for passing to a remote host that does not share
    /// the master's `~/.ssh/config` aliases.
    pub target: crate::protocol::SshTarget,
    /// True when the local `~/.ssh/config` enables `ForwardAgent` (any value other than `no`).
    pub forward_agent_enabled: bool,
    /// Effective `AddressFamily` (`any`, `inet`, or `inet6`).
    pub address_family: SshAddressFamily,
    /// Effective `StrictHostKeyChecking` policy parsed from `ssh -G`.
    pub strict_host_key_checking: SshStrictHostKeyChecking,
    /// Effective `ProxyJump` (`None` if unset or `none`).
    pub proxy_jump: Option<String>,
    /// Effective `ProxyCommand` (`None` if unset or `none`).
    pub proxy_command: Option<String>,
}

fn contains_unexpanded_alias_token(value: &str) -> bool {
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch == '%' {
            // consume the escaped character (including `%%` so `%%n` is not treated as `%n`)
            if matches!(chars.next(), Some('n' | 'k' | 'C')) {
                return true;
            }
        }
    }
    false
}

impl ResolvedSshConfig {
    /// Select the concrete [`crate::HostKeyPolicy`] for non-agent-forwarded SSH connections:
    /// upgrade OpenSSH's default `ask` (which cannot prompt under `BatchMode=yes`) to TOFU
    /// `accept-new`, while leaving explicit `yes`, `accept-new`, `no`, and unknown values
    /// untouched so `~/.ssh/config` always wins.
    #[must_use]
    pub(crate) const fn host_key_policy(&self) -> crate::HostKeyPolicy {
        match self.strict_host_key_checking {
            SshStrictHostKeyChecking::Ask => crate::HostKeyPolicy::AcceptNew,
            SshStrictHostKeyChecking::Yes
            | SshStrictHostKeyChecking::AcceptNew
            | SshStrictHostKeyChecking::No
            | SshStrictHostKeyChecking::Unknown => crate::HostKeyPolicy::HonorConfig,
        }
    }

    /// Return true when both resolved configs unequivocally target the same SSH endpoint
    /// (`HostName`, `Port`, and proxy routing), justifying the same-host direct-TCP shortcut even
    /// when operand usernames or aliases differ.
    #[must_use]
    pub fn same_endpoint(&self, other: &Self) -> bool {
        if !self.target.host.eq_ignore_ascii_case(&other.target.host) {
            return false;
        }
        if self.target.port.unwrap_or(22) != other.target.port.unwrap_or(22) {
            return false;
        }
        if self.proxy_jump != other.proxy_jump || self.proxy_command != other.proxy_command {
            return false;
        }
        // `ssh -G` leaves `%n`, `%k`, and `%C` (original-alias-dependent tokens) unexpanded inside
        // ProxyCommand / ProxyJump; when the original host operands differ, a parameterized proxy
        // can still route to distinct endpoints even when `HostName` and `User` match.
        if !self
            .original_host
            .eq_ignore_ascii_case(&other.original_host)
            && (self
                .proxy_command
                .as_deref()
                .is_some_and(contains_unexpanded_alias_token)
                || self
                    .proxy_jump
                    .as_deref()
                    .is_some_and(contains_unexpanded_alias_token))
        {
            return false;
        }
        // `ssh -G` leaves `%r` / `%u` tokens unexpanded inside ProxyCommand / ProxyJump; when the
        // effective user differs, a proxy command or parameterized jump could still route to
        // distinct endpoints.
        if self.target.user != other.target.user
            && (self.proxy_command.is_some()
                || self.proxy_jump.as_deref().is_some_and(|p| p.contains('%')))
        {
            return false;
        }
        true
    }
}

/// Parse the `key value` output of `ssh -G` into a [`ResolvedSshConfig`].
pub(crate) fn parse_ssh_g_output(
    output: &str,
    fallback: &crate::SshSession,
) -> anyhow::Result<ResolvedSshConfig> {
    let mut hostname: Option<String> = None;
    let mut user: Option<String> = None;
    let mut port: Option<u16> = None;
    let mut forward_agent_enabled = false;
    let mut saw_forward_agent = false;
    let mut address_family = SshAddressFamily::Any;
    let mut saw_address_family = false;
    let mut strict_host_key_checking = SshStrictHostKeyChecking::Unknown;
    let mut saw_strict_host_key_checking = false;
    let mut proxy_jump: Option<String> = None;
    let mut saw_proxy_jump = false;
    let mut proxy_command: Option<String> = None;
    let mut saw_proxy_command = false;
    for raw_line in output.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once(char::is_whitespace) else {
            continue;
        };
        let value = value.trim();
        if key.eq_ignore_ascii_case("hostname") && hostname.is_none() && !value.is_empty() {
            hostname = Some(value.to_owned());
        } else if key.eq_ignore_ascii_case("user") && user.is_none() && !value.is_empty() {
            user = Some(value.to_owned());
        } else if key.eq_ignore_ascii_case("port") && port.is_none() && !value.is_empty() {
            let parsed = value
                .parse::<u16>()
                .with_context(|| format!("invalid port in `ssh -G` output: {value}"))?;
            if parsed > 0 {
                port = Some(parsed);
            }
        } else if key.eq_ignore_ascii_case("forwardagent") && !saw_forward_agent {
            saw_forward_agent = true;
            forward_agent_enabled = !value.eq_ignore_ascii_case("no")
                && !value.eq_ignore_ascii_case("none")
                && !value.eq_ignore_ascii_case("false");
        } else if key.eq_ignore_ascii_case("addressfamily") && !saw_address_family {
            saw_address_family = true;
            address_family = if value.eq_ignore_ascii_case("inet6") {
                SshAddressFamily::Inet6
            } else if value.eq_ignore_ascii_case("inet") {
                SshAddressFamily::Inet
            } else {
                SshAddressFamily::Any
            };
        } else if key.eq_ignore_ascii_case("stricthostkeychecking") && !saw_strict_host_key_checking
        {
            saw_strict_host_key_checking = true;
            strict_host_key_checking =
                if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes") {
                    SshStrictHostKeyChecking::Yes
                } else if value.eq_ignore_ascii_case("false")
                    || value.eq_ignore_ascii_case("no")
                    || value.eq_ignore_ascii_case("off")
                {
                    SshStrictHostKeyChecking::No
                } else if value.eq_ignore_ascii_case("accept-new") {
                    SshStrictHostKeyChecking::AcceptNew
                } else if value.eq_ignore_ascii_case("ask") {
                    SshStrictHostKeyChecking::Ask
                } else {
                    SshStrictHostKeyChecking::Unknown
                };
        } else if key.eq_ignore_ascii_case("proxyjump") && !saw_proxy_jump {
            saw_proxy_jump = true;
            if !value.is_empty() && !value.eq_ignore_ascii_case("none") {
                proxy_jump = Some(value.to_owned());
            }
        } else if key.eq_ignore_ascii_case("proxycommand") && !saw_proxy_command {
            saw_proxy_command = true;
            if !value.is_empty() && !value.eq_ignore_ascii_case("none") {
                proxy_command = Some(value.to_owned());
            }
        }
    }
    let host = hostname.unwrap_or_else(|| fallback.openssh_host().to_owned());
    let target = crate::protocol::SshTarget {
        user: user.or_else(|| fallback.user.clone()),
        host,
        port: port.or(fallback.port),
    };
    Ok(ResolvedSshConfig {
        original_host: fallback.openssh_host().to_owned(),
        target,
        forward_agent_enabled,
        address_family,
        strict_host_key_checking,
        proxy_jump,
        proxy_command,
    })
}

/// Resolve a session's effective SSH target, `ForwardAgent`, `AddressFamily`, and proxy settings
/// locally using `ssh -G`.
///
/// Runs purely locally without opening any network connection.
///
/// # Errors
///
/// Returns an error if `ssh -G` fails to spawn, times out, exits with a non-zero status, produces
/// non-UTF-8 or truncated output, or contains invalid configuration directives.
pub async fn resolve_ssh_config(
    session: &crate::SshSession,
    timeout: std::time::Duration,
    cleanup: &crate::RemoteCleanup,
) -> anyhow::Result<ResolvedSshConfig> {
    resolve_ssh_config_with_override(session, None, timeout, cleanup).await
}

pub(crate) async fn resolve_ssh_config_with_override(
    session: &crate::SshSession,
    hostname_override: Option<std::net::IpAddr>,
    timeout: std::time::Duration,
    cleanup: &crate::RemoteCleanup,
) -> anyhow::Result<ResolvedSshConfig> {
    resolve_ssh_config_with_program(
        session,
        hostname_override,
        std::path::Path::new("ssh"),
        timeout,
        cleanup,
    )
    .await
}

async fn resolve_ssh_config_with_program(
    session: &crate::SshSession,
    hostname_override: Option<std::net::IpAddr>,
    ssh_program: &std::path::Path,
    timeout: std::time::Duration,
    cleanup: &crate::RemoteCleanup,
) -> anyhow::Result<ResolvedSshConfig> {
    let mut cmd = crate::ssh_master_launcher_command(ssh_program);
    cmd.kill_on_drop(true)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .arg("-G")
        // OpenSSH rejects `ssh -G` when the matched host sets `ForkAfterAuthentication yes`
        .args(["-o", "ForkAfterAuthentication=no"]);
    if let Some(ip) = hostname_override {
        cmd.arg("-o").arg(format!("HostName={ip}"));
    }
    if let Some(port) = session.port {
        cmd.arg("-p").arg(port.to_string());
    }
    if let Some(user) = session.user.as_deref() {
        cmd.arg("-l").arg(user);
    }
    cmd.arg("--").arg(session.openssh_host());
    let raw_child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn `ssh -G` for '{}'", session.host))?;
    let mut child = crate::ManagedChildProcess::new(raw_child, cleanup.clone());
    let stdout = child
        .child_mut()
        .stdout
        .take()
        .context("`ssh -G` stdout was not piped")?;
    let stderr = child
        .child_mut()
        .stderr
        .take()
        .context("`ssh -G` stderr was not piped")?;
    let output = tokio::time::timeout(timeout, async {
        let (status, stdout, stderr) = tokio::join!(
            child.wait(),
            crate::drain_bounded_output(stdout, crate::DIAGNOSTIC_CAPTURE_LIMIT),
            crate::drain_bounded_output(stderr, crate::DIAGNOSTIC_CAPTURE_LIMIT),
        );
        let status = status.context("failed to wait for `ssh -G`")?;
        anyhow::Ok((status, stdout, stderr))
    })
    .await
    .with_context(|| {
        format!(
            "`ssh -G` for '{}' timed out after {}",
            session.host,
            humantime::format_duration(timeout)
        )
    })??;
    let (status, stdout, stderr) = output;
    if !status.success() {
        anyhow::bail!(
            "`ssh -G` for '{}' failed with {status}: {}",
            session.host,
            stderr.rendered().trim()
        );
    }
    let stdout_bytes = crate::finish_remote_output_capture("`ssh -G`", "stdout", stdout, true)?;
    let stdout = String::from_utf8(stdout_bytes)
        .with_context(|| format!("`ssh -G` output for '{}' was not valid UTF-8", session.host))?;
    parse_ssh_g_output(&stdout, session)
}

fn write_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn write_ssh_string(buf: &mut Vec<u8>, value: &[u8]) {
    let len = u32::try_from(value.len()).expect("SSH mux string length fits u32");
    write_u32(buf, len);
    buf.extend_from_slice(value);
}

fn write_tcp_endpoint(buf: &mut Vec<u8>, host: &str, port: u32) {
    write_ssh_string(buf, host.as_bytes());
    write_u32(buf, port);
}

fn read_u32(input: &mut &[u8]) -> anyhow::Result<u32> {
    if input.len() < 4 {
        anyhow::bail!("truncated u32 in OpenSSH mux packet");
    }
    let (head, rest) = input.split_at(4);
    *input = rest;
    Ok(u32::from_be_bytes(head.try_into().unwrap()))
}

fn read_ssh_string(input: &mut &[u8]) -> anyhow::Result<String> {
    let len = read_u32(input)? as usize;
    if input.len() < len {
        anyhow::bail!("truncated string in OpenSSH mux packet (expected {len} bytes)");
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(String::from_utf8_lossy(head).into_owned())
}

fn frame_mux_payload(payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).expect("SSH mux packet length fits u32");
    let mut framed = Vec::with_capacity(4 + payload.len());
    framed.extend_from_slice(&len.to_be_bytes());
    framed.extend_from_slice(payload);
    framed
}

fn encode_hello_packet() -> Vec<u8> {
    let mut payload = Vec::with_capacity(8);
    write_u32(&mut payload, MUX_MSG_HELLO);
    write_u32(&mut payload, SSHMUX_VER);
    frame_mux_payload(&payload)
}

fn decode_hello_packet(mut payload: &[u8]) -> anyhow::Result<u32> {
    let msg_type = read_u32(&mut payload)?;
    if msg_type != MUX_MSG_HELLO {
        anyhow::bail!("expected MUX_MSG_HELLO ({MUX_MSG_HELLO:#x}), got {msg_type:#x}");
    }
    let version = read_u32(&mut payload)?;
    if version != SSHMUX_VER {
        anyhow::bail!("unsupported OpenSSH mux protocol version {version} (expected {SSHMUX_VER})");
    }
    Ok(version)
}

fn encode_fwd_packet(
    msg_type: u32,
    request_id: u32,
    direction: ForwardDirection,
    listen_host: &str,
    listen_port: u32,
    connect_host: &str,
    connect_port: u32,
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(64);
    write_u32(&mut payload, msg_type);
    write_u32(&mut payload, request_id);
    write_u32(&mut payload, direction.mux_fwd_type());
    write_tcp_endpoint(&mut payload, listen_host, listen_port);
    write_tcp_endpoint(&mut payload, connect_host, connect_port);
    frame_mux_payload(&payload)
}

#[derive(Debug, PartialEq, Eq)]
enum MuxFwdReply {
    Ok,
    RemotePort(u16),
    PermissionDenied(String),
    Failure(String),
}

fn decode_fwd_reply(mut payload: &[u8], expected_request_id: u32) -> anyhow::Result<MuxFwdReply> {
    let msg_type = read_u32(&mut payload)?;
    let request_id = read_u32(&mut payload)?;
    if request_id != expected_request_id {
        anyhow::bail!(
            "mismatched OpenSSH mux reply request_id (expected {expected_request_id}, got {request_id})"
        );
    }
    match msg_type {
        MUX_S_OK => Ok(MuxFwdReply::Ok),
        MUX_S_REMOTE_PORT => {
            let port = read_u32(&mut payload)?;
            let port = u16::try_from(port)
                .ok()
                .filter(|p| *p != 0)
                .with_context(|| format!("invalid remote port allocated by sshd: {port}"))?;
            Ok(MuxFwdReply::RemotePort(port))
        }
        MUX_S_PERMISSION_DENIED => Ok(MuxFwdReply::PermissionDenied(read_ssh_string(
            &mut payload,
        )?)),
        MUX_S_FAILURE => Ok(MuxFwdReply::Failure(read_ssh_string(&mut payload)?)),
        other => anyhow::bail!("unexpected OpenSSH mux reply type {other:#x}"),
    }
}

struct MuxClient<S> {
    stream: tokio_util::codec::FramedRead<S, tokio_util::codec::LengthDelimitedCodec>,
    next_request_id: u32,
    pending_open: Option<OpenRequest>,
    opened: Vec<PrimaryForward>,
}

enum OpenRequest {
    Writing,
    AwaitingReply(u32, PrimaryForward),
}

impl MuxClient<tokio::net::UnixStream> {
    async fn connect(control_path: &std::path::Path) -> anyhow::Result<Self> {
        let stream = tokio::net::UnixStream::connect(control_path)
            .await
            .with_context(|| {
                format!(
                    "failed to connect to SSH control socket {}",
                    control_path.display()
                )
            })?;
        Self::handshake(stream).await
    }
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> MuxClient<S> {
    async fn handshake(stream: S) -> anyhow::Result<Self> {
        let decoder = tokio_util::codec::LengthDelimitedCodec::builder()
            .max_frame_length(MAX_MUX_PACKET_LEN)
            .new_codec();
        let mut client = Self {
            stream: tokio_util::codec::FramedRead::new(stream, decoder),
            next_request_id: 1,
            pending_open: None,
            opened: Vec::new(),
        };
        let hello = encode_hello_packet();
        client
            .stream
            .get_mut()
            .write_all(&hello)
            .await
            .context("failed to write OpenSSH mux HELLO")?;
        client
            .stream
            .get_mut()
            .flush()
            .await
            .context("failed to flush OpenSSH mux HELLO")?;
        let reply = client.read_packet().await?;
        decode_hello_packet(&reply)?;
        Ok(client)
    }

    async fn read_packet(&mut self) -> anyhow::Result<bytes::BytesMut> {
        self.stream
            .next()
            .await
            .context("OpenSSH mux socket closed before its reply")?
            .context("failed to read OpenSSH mux packet")
    }

    fn alloc_request_id(&mut self) -> u32 {
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        id
    }

    async fn send_fwd_request(
        &mut self,
        msg_type: u32,
        request: PrimaryForward,
    ) -> anyhow::Result<MuxFwdReply> {
        let request_id = self.write_fwd_request(msg_type, request).await?;
        let reply = self.read_packet().await?;
        let reply = decode_fwd_reply(&reply, request_id)?;
        self.pending_open = None;
        if msg_type == MUX_C_OPEN_FWD
            && matches!(reply, MuxFwdReply::Ok | MuxFwdReply::RemotePort(_))
        {
            self.opened.push(request);
        }
        Ok(reply)
    }

    async fn write_fwd_request(
        &mut self,
        msg_type: u32,
        forward: PrimaryForward,
    ) -> anyhow::Result<u32> {
        let id = self.alloc_request_id();
        let packet = encode_fwd_packet(
            msg_type,
            id,
            forward.direction,
            &forward.listen_addr.ip().to_string(),
            u32::from(forward.listen_addr.port()),
            &forward.target_addr.ip().to_string(),
            u32::from(forward.target_addr.port()),
        );
        if msg_type == MUX_C_OPEN_FWD {
            self.pending_open = Some(OpenRequest::Writing);
        }
        self.stream
            .get_mut()
            .write_all(&packet)
            .await
            .context("failed to send OpenSSH mux forwarding request")?;
        // once the complete frame is in the socket, OpenSSH can open the listener even if the
        // caller never receives its reply. A partial frame cannot open one.
        if msg_type == MUX_C_OPEN_FWD {
            self.pending_open = Some(OpenRequest::AwaitingReply(id, forward));
        }
        self.stream
            .get_mut()
            .flush()
            .await
            .context("failed to flush OpenSSH mux forwarding request")?;
        Ok(id)
    }

    async fn open_remote_forward(
        &mut self,
        target: std::net::SocketAddr,
        listen_ip: std::net::IpAddr,
    ) -> anyhow::Result<std::net::SocketAddr> {
        let listen_host = listen_ip.to_string();
        match self
            .send_fwd_request(
                MUX_C_OPEN_FWD,
                PrimaryForward {
                    direction: ForwardDirection::Remote,
                    listen_addr: std::net::SocketAddr::new(listen_ip, 0),
                    target_addr: target,
                },
            )
            .await?
        {
            MuxFwdReply::RemotePort(port) => Ok(std::net::SocketAddr::new(listen_ip, port)),
            MuxFwdReply::Ok => {
                anyhow::bail!("sshd returned MUX_S_OK without an allocated remote port")
            }
            MuxFwdReply::PermissionDenied(reason) => anyhow::bail!(
                "remote SSH server denied reverse port forwarding (-R) on {listen_host} to {target}: {reason}. \
                 Ensure `AllowTcpForwarding` is enabled (yes or remote) in sshd_config on the remote host."
            ),
            MuxFwdReply::Failure(reason) => anyhow::bail!(
                "remote SSH server failed to open reverse port forward (-R) on {listen_host} to {target}: {reason}. \
                 Ensure `AllowTcpForwarding` is enabled (yes or remote) in sshd_config on the remote host."
            ),
        }
    }

    async fn open_local_forward(
        &mut self,
        target: std::net::SocketAddr,
        listen_ip: std::net::IpAddr,
    ) -> anyhow::Result<std::net::SocketAddr> {
        let listen_host = listen_ip.to_string();
        let mut last_failure = None;
        for _ in 0..LOCAL_PORT_BIND_ATTEMPTS {
            let probe = std::net::TcpListener::bind((listen_ip, 0)).with_context(|| {
                format!(
                    "failed to reserve an ephemeral loopback port on {listen_host} for SSH -L forwarding"
                )
            })?;
            let port = probe
                .local_addr()
                .context("failed to inspect reserved loopback port")?
                .port();
            drop(probe);
            match self
                .send_fwd_request(
                    MUX_C_OPEN_FWD,
                    PrimaryForward {
                        direction: ForwardDirection::Local,
                        listen_addr: std::net::SocketAddr::new(listen_ip, port),
                        target_addr: target,
                    },
                )
                .await?
            {
                MuxFwdReply::Ok => {
                    return Ok(std::net::SocketAddr::new(listen_ip, port));
                }
                MuxFwdReply::RemotePort(_) => {
                    anyhow::bail!("unexpected MUX_S_REMOTE_PORT reply to local (-L) forward")
                }
                MuxFwdReply::PermissionDenied(reason) => anyhow::bail!(
                    "SSH multiplex master denied local port forwarding (-L) on {listen_host} to {target}: {reason}"
                ),
                MuxFwdReply::Failure(reason) => {
                    tracing::debug!(
                        port,
                        listen_host,
                        "SSH -L bind collision or failure on {listen_host}:{port}: {reason}; retrying"
                    );
                    last_failure = Some(reason);
                }
            }
        }
        anyhow::bail!(
            "failed to open local SSH port forward (-L) on {listen_host} to {target} after {LOCAL_PORT_BIND_ATTEMPTS} attempts: {}",
            last_failure.unwrap_or_else(|| "unknown mux error".to_owned())
        )
    }

    async fn open_forward_on_ip(
        &mut self,
        direction: ForwardDirection,
        target: std::net::SocketAddr,
        listen_ip: std::net::IpAddr,
    ) -> anyhow::Result<std::net::SocketAddr> {
        match direction {
            ForwardDirection::Local => self.open_local_forward(target, listen_ip).await,
            ForwardDirection::Remote => self.open_remote_forward(target, listen_ip).await,
        }
    }

    async fn open_forward(
        &mut self,
        direction: ForwardDirection,
        target: std::net::SocketAddr,
        address_family: SshAddressFamily,
    ) -> anyhow::Result<std::net::SocketAddr> {
        let preferred = address_family.loopback_ip();
        match self.open_forward_on_ip(direction, target, preferred).await {
            Ok(addr) => Ok(addr),
            Err(first_err) => {
                if self.pending_open.is_some() {
                    return Err(first_err);
                }
                let Some(fallback) = address_family.fallback_loopback_ip_for(direction) else {
                    return Err(first_err);
                };
                tracing::debug!(
                    "SSH {direction:?} forward on {preferred} failed ({first_err:#}); retrying on {fallback}"
                );
                self.open_forward_on_ip(direction, target, fallback)
                    .await
                    .map_err(|fallback_err| {
                        fallback_err.context(format!(
                            "preferred loopback {preferred} also failed: {first_err:#}"
                        ))
                    })
            }
        }
    }

    async fn close_forward(&mut self, forward: PrimaryForward) -> anyhow::Result<()> {
        let reply = self.send_fwd_request(MUX_C_CLOSE_FWD, forward).await?;
        forward.check_closed(reply)
    }

    async fn close_pending(mut self) -> anyhow::Result<()> {
        let Some(OpenRequest::AwaitingReply(open_id, forward)) = self.pending_open.take() else {
            return Ok(());
        };
        // OpenSSH pauses this mux connection until sshd confirms a reverse OPEN. Queueing
        // CLOSE here preserves that order even when we have read only part of the OPEN reply.
        let close_id = self.write_fwd_request(MUX_C_CLOSE_FWD, forward).await?;
        let opened = self.read_packet().await?;
        let opened = decode_fwd_reply(&opened, open_id)?;
        let closed = self.read_packet().await?;
        let closed = decode_fwd_reply(&closed, close_id)?;
        if matches!(opened, MuxFwdReply::Ok | MuxFwdReply::RemotePort(_)) {
            forward.check_closed(closed)?;
        }
        Ok(())
    }
}

impl<S> MuxClient<S> {
    fn try_map_stream<T>(
        self,
        convert: impl FnOnce(S) -> std::io::Result<T>,
    ) -> std::io::Result<MuxClient<T>> {
        let parts = self.stream.into_parts();
        let mut stream = tokio_util::codec::FramedRead::new(convert(parts.io)?, parts.codec);
        *stream.read_buffer_mut() = parts.read_buf;
        Ok(MuxClient {
            stream,
            next_request_id: self.next_request_id,
            pending_open: self.pending_open,
            opened: self.opened,
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct PrimaryForward {
    direction: ForwardDirection,
    // the original listen endpoint is also the CLOSE key, including port zero for a dynamic -R
    listen_addr: std::net::SocketAddr,
    target_addr: std::net::SocketAddr,
}

impl PrimaryForward {
    fn check_closed(self, reply: MuxFwdReply) -> anyhow::Result<()> {
        match reply {
            MuxFwdReply::Ok | MuxFwdReply::RemotePort(_) => Ok(()),
            MuxFwdReply::PermissionDenied(reason) | MuxFwdReply::Failure(reason) => {
                anyhow::bail!(
                    "failed to close SSH port forward {} -> {}: {reason}",
                    self.listen_addr,
                    self.target_addr
                )
            }
        }
    }
}

/// Active set of 1..=K SSH port forwards carrying source↔destination control and data traffic.
///
/// Dropping this value closes shared primary forwards and releases owned SSH sessions through
/// [`crate::RemoteCleanup`]. [`Self::close`] also waits for the primary forwards to close.
pub struct SshTunnelSet {
    control_addr: std::net::SocketAddr,
    data_addrs: Vec<std::net::SocketAddr>,
    requested_tunnels: usize,
    primary_forwards: Option<PrimaryForwards>,
    owned_sessions: Vec<crate::ManagedSshSession>,
}

impl std::fmt::Debug for SshTunnelSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SshTunnelSet")
            .field("control_addr", &self.control_addr)
            .field("data_addrs", &self.data_addrs)
            .field("requested_tunnels", &self.requested_tunnels)
            .field("owned_sessions", &self.owned_sessions.len())
            .finish_non_exhaustive()
    }
}

impl SshTunnelSet {
    /// Forwarded loopback address for the source↔destination control stream.
    #[must_use]
    pub fn control_addr(&self) -> std::net::SocketAddr {
        self.control_addr
    }

    /// Forwarded loopback addresses for pooled data streams (one per active SSH tunnel, or empty
    /// for `--dry-run`).
    #[must_use]
    pub fn data_addrs(&self) -> &[std::net::SocketAddr] {
        &self.data_addrs
    }

    #[cfg(test)]
    pub(crate) fn owned_session_pids(&self) -> Vec<u32> {
        self.owned_sessions
            .iter()
            .filter_map(crate::ManagedSshSession::launcher_pid)
            .collect()
    }

    /// Number of active independent SSH tunnel connections backing this set (always >= 1).
    #[must_use]
    fn tunnel_count(&self) -> usize {
        self.data_addrs.len().max(1)
    }

    /// Human-readable tunnel count description for slow-path notices.
    #[must_use]
    pub fn format_tunnel_summary(&self) -> String {
        let active = self.tunnel_count();
        if active < self.requested_tunnels {
            format!(
                "{active} of {} requested parallel tunnels",
                self.requested_tunnels
            )
        } else if active == 1 {
            "1 tunnel".to_owned()
        } else {
            format!("{active} parallel tunnels")
        }
    }

    /// Open `1..=requested_tunnels` port forwards reusing an existing `PreparedRcpd` session as
    /// tunnel #1 and spawning up to `requested_tunnels - 1` extra independent SSH connections in
    /// parallel for data striping.
    ///
    /// Extra tunnels try `node_endpoint` first when available, verify `expected_peer` before
    /// advertising any forwarded port, and degrade gracefully down to 1 if `sshd` rate-limits
    /// additional connections or routes them to another load-balanced backend.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors PreparedRcpd::open_ssh_tunnels inputs for reusing an existing mux session and opening verified extra tunnels"
    )]
    pub(crate) async fn open_on_existing_session(
        direction: ForwardDirection,
        primary: &crate::ManagedSshSession,
        session: &crate::SshSession,
        target_control: std::net::SocketAddr,
        target_data: Option<std::net::SocketAddr>,
        requested_tunnels: usize,
        address_family: SshAddressFamily,
        expected_peer: Option<&crate::protocol::PeerIdentity>,
        node_endpoint: Option<std::net::SocketAddr>,
        keepalive_sec: u64,
        timeout: std::time::Duration,
        cleanup: &crate::RemoteCleanup,
        local_operand_roots: &[std::path::PathBuf],
    ) -> anyhow::Result<Self> {
        let requested_tunnels = if target_data.is_some() {
            requested_tunnels.max(1)
        } else {
            1
        };
        let deadline = checked_deadline(timeout);
        let primary_control_path = primary.control_path();
        let (control_addr, primary_data_addr, primary_forwards) =
            open_primary_forwards_with_timeout(
                &primary_control_path,
                direction,
                target_control,
                target_data,
                address_family,
                timeout,
                Some((cleanup, primary.0.primary_forwards.clone())),
            )
            .await?;
        let mut data_addrs = Vec::with_capacity(requested_tunnels);
        if let Some(addr) = primary_data_addr {
            data_addrs.push(addr);
        }
        let extra_address_family = match direction {
            ForwardDirection::Local => address_family,
            // prefer the loopback family the remote sshd actually accepted for tunnel #1 so extra
            // tunnels avoid repeating a rejected preferred address (e.g. under PermitListen).
            ForwardDirection::Remote => {
                if control_addr.is_ipv6() {
                    SshAddressFamily::Inet6
                } else {
                    SshAddressFamily::Inet
                }
            }
        };
        let mut owned_sessions = Vec::new();
        if let Some(target_data) = target_data
            && requested_tunnels > 1
        {
            if let Some(expected) = expected_peer {
                if !remaining_budget(deadline).is_zero() {
                    let host_key_policy = primary.host_key_policy();
                    let unpinned_opts = crate::SshConnectOptions {
                        keepalive_sec,
                        agent_forward: crate::AgentForwardMode::Off,
                        host_key_policy,
                        hostname_override: None,
                    };
                    let pinned = resolve_pinned_session_and_options(
                        session,
                        node_endpoint,
                        keepalive_sec,
                        host_key_policy,
                        deadline,
                        cleanup,
                    )
                    .await;
                    let extra = open_extra_data_tunnels(
                        direction,
                        session,
                        unpinned_opts,
                        pinned.as_ref(),
                        target_data,
                        extra_address_family,
                        Some(expected),
                        requested_tunnels - 1,
                        deadline,
                        cleanup,
                        local_operand_roots,
                    )
                    .await;
                    for (extra_session, addr) in extra {
                        owned_sessions.push(extra_session);
                        data_addrs.push(addr);
                    }
                }
            } else {
                tracing::debug!(
                    requested_tunnels,
                    "skipping extra SSH data tunnels because expected peer identity is unavailable"
                );
            }
        }
        Ok(Self {
            control_addr,
            data_addrs,
            requested_tunnels,
            primary_forwards,
            owned_sessions,
        })
    }

    /// Open `1..=requested_tunnels` direct `-L` tunnels from a destination `rcpd` directly to the
    /// source host (3-host mode, zero master relay).
    ///
    /// When `source_node_endpoint` is available, destination attempts to pin directly to the
    /// specific node running `source rcpd` first. When `expected_peer` is provided, tunnel #1 fails
    /// explicitly if it connects to a different peer behind a load-balanced hostname, and optional
    /// extra tunnels `2..=K` are verified before advertising their ports (degrading gracefully down
    /// to 1). `admitted_tunnels` caps total local SSH tunnel processes to destination descriptor
    /// headroom while keeping `requested_tunnels` for notice reporting.
    ///
    /// # Errors
    ///
    /// Returns an error if establishing or verifying the primary SSH session fails (including peer
    /// identity mismatch or timeout), or if opening the primary `-L` port forward fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "public 3-host direct tunnel opener wiring source target, endpoints, tunnel caps, peer identity, timeouts, and cleanup scope"
    )]
    pub async fn open_direct_local_tunnels(
        source_ssh: &crate::protocol::SshTarget,
        target_control: std::net::SocketAddr,
        target_data: Option<std::net::SocketAddr>,
        requested_tunnels: usize,
        admitted_tunnels: Option<usize>,
        expected_peer: Option<&crate::protocol::PeerIdentity>,
        source_node_endpoint: Option<std::net::SocketAddr>,
        keepalive_sec: u64,
        timeout: std::time::Duration,
        cleanup: &crate::RemoteCleanup,
        local_operand_roots: &[std::path::PathBuf],
    ) -> anyhow::Result<Self> {
        let requested_tunnels = if target_data.is_some() {
            requested_tunnels.max(1)
        } else {
            1
        };
        let max_tunnels = admitted_tunnels
            .map_or(requested_tunnels, |cap| requested_tunnels.min(cap.max(1)))
            .max(1);
        let deadline = checked_deadline(timeout);
        let base_session = crate::SshSession::from(source_ssh);
        let config_timeout =
            (remaining_budget(deadline) / 2).min(std::time::Duration::from_secs(5));
        let (address_family, host_key_policy) = if config_timeout.is_zero() {
            (SshAddressFamily::Any, crate::HostKeyPolicy::HonorConfig)
        } else {
            resolve_ssh_config(&base_session, config_timeout, cleanup)
                .await
                .map_or(
                    (SshAddressFamily::Any, crate::HostKeyPolicy::HonorConfig),
                    |resolved| (resolved.address_family, resolved.host_key_policy()),
                )
        };
        let exclusions: std::sync::Arc<[std::path::PathBuf]> = local_operand_roots.to_vec().into();
        let preparation = crate::PreparationContext::uncancelled(cleanup.clone())
            .with_control_directory_exclusions(exclusions);
        let unpinned_opts = crate::SshConnectOptions {
            keepalive_sec,
            agent_forward: crate::AgentForwardMode::Off,
            host_key_policy,
            hostname_override: None,
        };
        let pinned_candidate = resolve_pinned_session_and_options(
            &base_session,
            source_node_endpoint,
            keepalive_sec,
            host_key_policy,
            deadline,
            cleanup,
        )
        .await;
        let (primary_session, extra_primary_session, extra_primary_opts, extra_pinned) =
            connect_verified_three_host_primary(
                &base_session,
                unpinned_opts,
                pinned_candidate.as_ref(),
                expected_peer,
                source_node_endpoint,
                &preparation,
                deadline,
            )
            .await?;
        let remaining = remaining_budget(deadline);
        let (control_addr, primary_data_addr, _) = open_primary_forwards_with_timeout(
            &primary_session.control_path(),
            ForwardDirection::Local,
            target_control,
            target_data,
            address_family,
            remaining,
            None,
        )
        .await?;
        let mut owned_sessions = Vec::with_capacity(max_tunnels);
        owned_sessions.push(primary_session);
        let mut data_addrs = Vec::with_capacity(max_tunnels);
        if let Some(addr) = primary_data_addr {
            data_addrs.push(addr);
        }
        if let Some(target_data) = target_data
            && max_tunnels > 1
        {
            let extra = open_extra_data_tunnels(
                ForwardDirection::Local,
                &extra_primary_session,
                extra_primary_opts,
                extra_pinned.as_ref(),
                target_data,
                address_family,
                expected_peer,
                max_tunnels - 1,
                deadline,
                cleanup,
                local_operand_roots,
            )
            .await;
            for (extra_session, addr) in extra {
                owned_sessions.push(extra_session);
                data_addrs.push(addr);
            }
        }
        Ok(Self {
            control_addr,
            data_addrs,
            requested_tunnels,
            primary_forwards: None,
            owned_sessions,
        })
    }

    /// Politely close any forwards opened on a caller-owned primary SSH session and tear down
    /// owned tunnel sessions.
    pub async fn close(mut self) {
        if let Some(mut primary) = self.primary_forwards.take() {
            primary.close().await;
        }
        drop(self.owned_sessions);
    }
}

fn is_loopback_ssh_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn usable_node_endpoint(
    session: &crate::SshSession,
    node_endpoint: Option<std::net::SocketAddr>,
) -> Option<std::net::SocketAddr> {
    let endpoint = node_endpoint?;
    if endpoint.ip().is_unspecified() || endpoint.port() == 0 {
        return None;
    }
    if endpoint.ip().is_loopback() && !is_loopback_ssh_host(session.openssh_host()) {
        return None;
    }
    Some(endpoint)
}

fn pinned_session_and_options(
    base: &crate::SshSession,
    node_endpoint: Option<std::net::SocketAddr>,
    keepalive_sec: u64,
    host_key_policy: crate::HostKeyPolicy,
) -> Option<(crate::SshSession, crate::SshConnectOptions)> {
    let endpoint = usable_node_endpoint(base, node_endpoint)?;
    let already_exact = base
        .openssh_host()
        .parse::<std::net::IpAddr>()
        .ok()
        .is_some_and(|ip| ip == endpoint.ip())
        && base.port.unwrap_or(22) == endpoint.port();
    if already_exact {
        return None;
    }
    let pinned_session = crate::SshSession {
        user: base.user.clone(),
        host: base.host.clone(),
        port: Some(endpoint.port()),
    };
    let options = crate::SshConnectOptions {
        keepalive_sec,
        agent_forward: crate::AgentForwardMode::Off,
        host_key_policy,
        hostname_override: Some(endpoint.ip()),
    };
    Some((pinned_session, options))
}

async fn resolve_pinned_session_and_options(
    base: &crate::SshSession,
    node_endpoint: Option<std::net::SocketAddr>,
    keepalive_sec: u64,
    base_host_key_policy: crate::HostKeyPolicy,
    deadline: Option<tokio::time::Instant>,
    cleanup: &crate::RemoteCleanup,
) -> Option<(crate::SshSession, crate::SshConnectOptions)> {
    let (pinned_session, mut pinned_opts) =
        pinned_session_and_options(base, node_endpoint, keepalive_sec, base_host_key_policy)?;
    // when base resolved to TOFU `AcceptNew`, re-evaluate `ssh -G` with `-o HostName=<ip>` and
    // `-p <port>` so OpenSSH `Match host` / `Match port` `StrictHostKeyChecking yes` rules are
    // never bypassed by CLI `-o StrictHostKeyChecking=accept-new`.
    if pinned_opts.host_key_policy == crate::HostKeyPolicy::AcceptNew {
        let config_timeout =
            (remaining_budget(deadline) / 2).min(std::time::Duration::from_secs(5));
        pinned_opts.host_key_policy = if config_timeout.is_zero() {
            crate::HostKeyPolicy::HonorConfig
        } else {
            resolve_ssh_config_with_override(
                &pinned_session,
                pinned_opts.hostname_override,
                config_timeout,
                cleanup,
            )
            .await
            .map_or(crate::HostKeyPolicy::HonorConfig, |resolved| {
                resolved.host_key_policy()
            })
        };
    }
    Some((pinned_session, pinned_opts))
}

async fn try_connect_pinned_three_host_primary(
    pinned_session: &crate::SshSession,
    pinned_opts: crate::SshConnectOptions,
    expected_peer: Option<&crate::protocol::PeerIdentity>,
    fallback_host: &str,
    preparation: &crate::PreparationContext,
    deadline: Option<tokio::time::Instant>,
) -> Option<crate::ManagedSshSession> {
    let remaining = remaining_budget(deadline);
    // cap speculative node pinning so an unreachable internal NAT/VPC address never stalls
    // longer than 3s and always leaves at least half the budget for the configured target
    let pinned_budget = (remaining / 2).min(std::time::Duration::from_secs(3));
    let pinned_deadline = checked_deadline(pinned_budget);
    let session = match crate::setup_ssh_session_with_options(
        pinned_session,
        preparation,
        crate::BootstrapDeadline::new(pinned_budget),
        pinned_opts,
    )
    .await
    {
        Ok(session) => session,
        Err(error) => {
            tracing::debug!(
                node = ?pinned_opts.hostname_override,
                port = ?pinned_session.port,
                "pinned 3-host SSH connection to source node failed ({error:#}); falling back to '{fallback_host}'"
            );
            return None;
        }
    };
    let Some(expected) = expected_peer else {
        return Some(session);
    };
    match crate::probe_peer_identity_and_endpoint(&session, remaining_budget(pinned_deadline)).await
    {
        Ok((actual, _)) if actual.matches(expected) => Some(session),
        Ok((actual, _)) => {
            tracing::debug!(
                expected = %expected.display_summary(),
                actual = %actual.display_summary(),
                "pinned 3-host SSH tunnel reached a different peer; trying configured source target"
            );
            drop(session);
            None
        }
        Err(error) => {
            tracing::debug!(
                "peer identity probe failed on pinned 3-host SSH tunnel ({error:#}); falling back to '{fallback_host}'"
            );
            drop(session);
            None
        }
    }
}

async fn connect_verified_three_host_primary(
    base_session: &crate::SshSession,
    unpinned_opts: crate::SshConnectOptions,
    pinned_candidate: Option<&(crate::SshSession, crate::SshConnectOptions)>,
    expected_peer: Option<&crate::protocol::PeerIdentity>,
    source_node_endpoint: Option<std::net::SocketAddr>,
    preparation: &crate::PreparationContext,
    deadline: Option<tokio::time::Instant>,
) -> anyhow::Result<(
    crate::ManagedSshSession,
    crate::SshSession,
    crate::SshConnectOptions,
    Option<(crate::SshSession, crate::SshConnectOptions)>,
)> {
    if let Some((pinned_session, pinned_opts)) = pinned_candidate
        && let Some(session) = try_connect_pinned_three_host_primary(
            pinned_session,
            *pinned_opts,
            expected_peer,
            &base_session.host,
            preparation,
            deadline,
        )
        .await
    {
        return Ok((session, pinned_session.clone(), *pinned_opts, None));
    }
    let session = crate::setup_ssh_session_with_options(
        base_session,
        preparation,
        crate::BootstrapDeadline::new(remaining_budget(deadline)),
        unpinned_opts,
    )
    .await
    .with_context(|| format_three_host_ssh_guidance(&base_session.host))?;
    let mut extra_pinned = None;
    if let Some(expected) = expected_peer {
        match crate::probe_peer_identity_and_endpoint(&session, remaining_budget(deadline)).await {
            Ok((actual, discovered_endpoint)) if actual.matches(expected) => {
                // when destination discovers a reachable node endpoint distinct from any
                // already-failed source_node_endpoint, use it to pin extra tunnels 2..=K
                if discovered_endpoint != source_node_endpoint || pinned_candidate.is_none() {
                    extra_pinned = resolve_pinned_session_and_options(
                        base_session,
                        discovered_endpoint,
                        unpinned_opts.keepalive_sec,
                        unpinned_opts.host_key_policy,
                        deadline,
                        &preparation.cleanup,
                    )
                    .await;
                }
            }
            Ok((actual, _)) => {
                drop(session);
                anyhow::bail!(format_three_host_peer_mismatch_error(
                    &base_session.host,
                    expected,
                    &actual,
                    source_node_endpoint,
                    pinned_candidate.is_some(),
                ));
            }
            Err(error) => {
                drop(session);
                return Err(error.context(format_three_host_peer_unverified_error(
                    &base_session.host,
                    expected,
                    source_node_endpoint,
                    pinned_candidate.is_some(),
                )));
            }
        }
    }
    Ok((session, base_session.clone(), unpinned_opts, extra_pinned))
}

fn format_three_host_pin_note(
    source_node_endpoint: Option<std::net::SocketAddr>,
    tried_pinning: bool,
) -> String {
    match (source_node_endpoint, tried_pinning) {
        (Some(ep), true) => {
            format!("direct node pinning to {ep} was not reachable from destination")
        }
        (Some(ep), false) => {
            format!("source reported endpoint {ep} which is not directly usable from destination")
        }
        (None, _) => "source did not expose a directly addressable node endpoint".to_owned(),
    }
}

fn format_three_host_peer_mismatch_error(
    source_host: &str,
    expected: &crate::protocol::PeerIdentity,
    actual: &crate::protocol::PeerIdentity,
    source_node_endpoint: Option<std::net::SocketAddr>,
    tried_pinning: bool,
) -> String {
    let pin_note = format_three_host_pin_note(source_node_endpoint, tried_pinning);
    format!(
        "3-host SSH tunnel from destination to '{source_host}' connected to peer ({}) \
         instead of the peer running source rcpd ({}) — '{source_host}' appears to be a \
         load-balanced SSH hostname and {pin_note}. To fix this:\n\
         - specify the concrete source node hostname/IP instead of the load-balanced alias, or\n\
         - run rcp directly on the source or destination host so data tunnels reuse the existing SSH session, or\n\
         - use direct TCP (--remote-transport=tcp) if source and destination can reach each other directly",
        actual.display_summary(),
        expected.display_summary(),
    )
}

fn format_three_host_peer_unverified_error(
    source_host: &str,
    expected: &crate::protocol::PeerIdentity,
    source_node_endpoint: Option<std::net::SocketAddr>,
    tried_pinning: bool,
) -> String {
    let pin_note = format_three_host_pin_note(source_node_endpoint, tried_pinning);
    format!(
        "3-host SSH tunnel from destination to '{source_host}' could not verify that it reached \
         the peer running source rcpd ({}) ({pin_note}). Refusing to forward traffic to an \
         unverified loopback endpoint. To fix this:\n\
         - allow POSIX `sh` execution on the destination→source SSH account so peer verification can run, or\n\
         - run rcp directly on the source or destination host so data tunnels reuse the existing SSH session, or\n\
         - use direct TCP (--remote-transport=tcp) if source and destination can reach each other directly",
        expected.display_summary(),
    )
}

fn format_three_host_ssh_guidance(source_host: &str) -> String {
    format!(
        "failed to establish direct SSH tunnel from destination to source '{source_host}'. \
         In 3-host mode rcp does not relay file data through the master host; to fix this:\n\
         - configure passwordless SSH authentication from the destination host to '{source_host}', or\n\
         - pass --ssh-forward-agent (or enable ForwardAgent in ~/.ssh/config for the destination host), or\n\
         - open firewall ports between source and destination and use --port-ranges with direct TCP, or\n\
         - run rcp directly on either the source or destination host"
    )
}

fn checked_deadline(timeout: std::time::Duration) -> Option<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(timeout)
}

fn remaining_budget(deadline: Option<tokio::time::Instant>) -> std::time::Duration {
    match deadline {
        Some(deadline) => deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .max(std::time::Duration::from_millis(100)),
        None => std::time::Duration::MAX,
    }
}

#[derive(Default, PartialEq, Eq)]
pub(crate) enum PrimaryForwardStatus {
    #[default]
    Ready,
    CleanupUnconfirmed,
}

pub(crate) type PrimaryForwardLock = std::sync::Arc<tokio::sync::Mutex<PrimaryForwardStatus>>;

struct PrimaryForwards {
    control_path: std::path::PathBuf,
    owner: Option<(
        crate::RemoteCleanup,
        tokio::sync::OwnedMutexGuard<PrimaryForwardStatus>,
    )>,
    opening: Option<MuxClient<tokio::net::UnixStream>>,
    opened: Vec<PrimaryForward>,
}

impl PrimaryForwards {
    // hand off cleanup before awaiting it, including on graceful close: any caller can disappear
    // mid-close. The worker owns the session lease until OpenSSH has processed its CLOSE requests.
    fn start_close(&mut self) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let (cleanup, mut lease) = self.owner.take()?;
        let pending = self.opening.take().and_then(|mut mux| {
            self.opened.append(&mut mux.opened);
            matches!(mux.pending_open, Some(OpenRequest::AwaitingReply(..)))
                .then(|| mux.try_map_stream(tokio::net::UnixStream::into_std))
        });
        if self.opened.is_empty() && pending.is_none() {
            return None;
        }
        let path = std::mem::take(&mut self.control_path);
        let opened = std::mem::take(&mut self.opened);
        let (done, finished) = tokio::sync::oneshot::channel();
        // a late CLOSE could remove a retry's identical reverse-forward tuple. Only a confirmed
        // rollback makes this master reusable, including when the worker cannot be started.
        *lease = PrimaryForwardStatus::CleanupUnconfirmed;
        let submitted = cleanup.submit_disposable("rcp-ssh-forward-cleanup", move || {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .enable_time()
                .build()
                .map_err(anyhow::Error::from)
                .and_then(|runtime| {
                    runtime.block_on(close_primary_forwards(&path, opened, pending))
                });
            match result {
                Ok(()) => *lease = PrimaryForwardStatus::Ready,
                Err(error) => {
                    tracing::debug!("SSH port forward cleanup was not confirmed: {error:#}");
                }
            }
            let _ = done.send(());
        });
        if let Err(error) = submitted {
            tracing::error!("failed to schedule SSH port forward cleanup: {error:#}");
            return None;
        }
        Some(finished)
    }

    async fn close(&mut self) {
        if let Some(finished) = self.start_close() {
            // the supervisor may be delayed before the worker even starts. It retains the lease
            // and finishes cleanup independently when the caller's grace expires.
            let _ = tokio::time::timeout(PRIMARY_FORWARD_CLOSE_GRACE, finished).await;
        }
    }
}

async fn close_primary_forwards(
    path: &std::path::Path,
    opened: Vec<PrimaryForward>,
    pending: Option<std::io::Result<MuxClient<std::os::unix::net::UnixStream>>>,
) -> anyhow::Result<()> {
    let confirmed = futures::future::join_all(
        opened
            .into_iter()
            .map(async |forward| MuxClient::connect(path).await?.close_forward(forward).await),
    );
    let outstanding = async {
        if let Some(mux) = pending {
            mux?.try_map_stream(tokio::net::UnixStream::from_std)?
                .close_pending()
                .await?;
        }
        anyhow::Ok(())
    };
    let (confirmed, outstanding) = tokio::time::timeout(PRIMARY_FORWARD_CLOSE_GRACE, async {
        tokio::join!(confirmed, outstanding)
    })
    .await
    .context("timed out closing SSH port forwards")?;
    for result in confirmed {
        result?;
    }
    outstanding
}

impl Drop for PrimaryForwards {
    fn drop(&mut self) {
        self.start_close();
    }
}

async fn open_primary_forwards_with_timeout(
    control_path: &std::path::Path,
    direction: ForwardDirection,
    target_control: std::net::SocketAddr,
    target_data: Option<std::net::SocketAddr>,
    address_family: SshAddressFamily,
    timeout: std::time::Duration,
    shared: Option<(&crate::RemoteCleanup, PrimaryForwardLock)>,
) -> anyhow::Result<(
    std::net::SocketAddr,
    Option<std::net::SocketAddr>,
    Option<PrimaryForwards>,
)> {
    let mut primary = PrimaryForwards {
        control_path: control_path.to_path_buf(),
        owner: None,
        opening: None,
        opened: Vec::new(),
    };
    let result = tokio::time::timeout(timeout, async {
        if let Some((cleanup, lease)) = shared {
            let lease = lease.lock_owned().await;
            anyhow::ensure!(
                *lease == PrimaryForwardStatus::Ready,
                "previous SSH port forward cleanup was not confirmed on this primary session"
            );
            primary.owner = Some((cleanup.clone(), lease));
        }
        let mux = primary
            .opening
            .insert(MuxClient::connect(control_path).await?);
        let control_addr = mux
            .open_forward(direction, target_control, address_family)
            .await?;
        let data_addr = if let Some(target_data) = target_data {
            let family = match direction {
                ForwardDirection::Local => address_family,
                ForwardDirection::Remote if control_addr.is_ipv6() => SshAddressFamily::Inet6,
                ForwardDirection::Remote => SshAddressFamily::Inet,
            };
            Some(mux.open_forward(direction, target_data, family).await?)
        } else {
            None
        };
        primary.opened = std::mem::take(&mut mux.opened);
        primary.opening = None;
        anyhow::Ok((control_addr, data_addr))
    })
    .await
    .with_context(|| {
        format!(
            "timed out opening SSH port forwards after {}",
            humantime::format_duration(timeout)
        )
    })
    .and_then(std::convert::identity);
    match result {
        Ok((control, data)) => Ok((control, data, primary.owner.is_some().then_some(primary))),
        Err(error) => {
            primary.close().await;
            Err(error)
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper passing borrowed target, peer identity, preparation context, mux semaphore, budget, and log labels across attempts"
)]
async fn connect_and_verify_extra_session(
    target_session: &crate::SshSession,
    options: crate::SshConnectOptions,
    expected_peer: Option<&crate::protocol::PeerIdentity>,
    preparation: &crate::PreparationContext,
    mux_semaphore: &tokio::sync::Semaphore,
    budget: std::time::Duration,
    tunnel_index: usize,
    label: &str,
) -> Option<crate::ManagedSshSession> {
    if budget.is_zero() {
        return None;
    }
    let attempt_deadline = checked_deadline(budget);
    let session = match crate::setup_ssh_session_with_options(
        target_session,
        preparation,
        crate::BootstrapDeadline::new(budget),
        options,
    )
    .await
    {
        Ok(session) => session,
        Err(error) => {
            tracing::debug!(
                tunnel_index,
                label,
                "extra SSH tunnel connection failed (degrading gracefully): {error:#}"
            );
            return None;
        }
    };
    if let Some(expected) = expected_peer {
        let probe_remaining = match attempt_deadline {
            Some(deadline) => deadline.saturating_duration_since(tokio::time::Instant::now()),
            None => budget,
        };
        if probe_remaining.is_zero() {
            tracing::debug!(
                tunnel_index,
                label,
                "skipping extra SSH tunnel: deadline elapsed before peer verification"
            );
            return None;
        }
        let Ok(_permit) = tokio::time::timeout(probe_remaining, mux_semaphore.acquire()).await
        else {
            tracing::debug!(
                tunnel_index,
                label,
                "skipping extra SSH tunnel: deadline elapsed waiting for peer probe slot"
            );
            return None;
        };
        let probe_remaining = match attempt_deadline {
            Some(deadline) => deadline.saturating_duration_since(tokio::time::Instant::now()),
            None => budget,
        };
        if probe_remaining.is_zero() {
            tracing::debug!(
                tunnel_index,
                label,
                "skipping extra SSH tunnel: deadline elapsed before peer verification"
            );
            return None;
        }
        match crate::probe_peer_identity_and_endpoint(&session, probe_remaining).await {
            Ok((actual, _)) if actual.matches(expected) => {}
            Ok((actual, _)) => {
                tracing::warn!(
                    tunnel_index,
                    label,
                    expected = %expected.display_summary(),
                    actual = %actual.display_summary(),
                    "dropping extra SSH tunnel that connected to a different peer behind a load-balanced hostname"
                );
                return None;
            }
            Err(error) => {
                tracing::debug!(
                    tunnel_index,
                    label,
                    "dropping unverified extra SSH tunnel (peer probe failed): {error:#}"
                );
                return None;
            }
        }
    }
    Some(session)
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper threading per-tunnel index, base/pinned targets, shared failure flag, deadlines, cleanup scope, and mux semaphore"
)]
async fn open_one_extra_data_tunnel(
    idx: usize,
    direction: ForwardDirection,
    base_session: &crate::SshSession,
    base_options: crate::SshConnectOptions,
    pinned_candidate: Option<&(crate::SshSession, crate::SshConnectOptions)>,
    pinned_failed: &std::sync::atomic::AtomicBool,
    target_data: std::net::SocketAddr,
    address_family: SshAddressFamily,
    expected_peer: Option<&crate::protocol::PeerIdentity>,
    extra_deadline: Option<tokio::time::Instant>,
    cleanup: &crate::RemoteCleanup,
    exclusions: &std::sync::Arc<[std::path::PathBuf]>,
    mux_semaphore: &tokio::sync::Semaphore,
) -> Option<(crate::ManagedSshSession, std::net::SocketAddr)> {
    let remaining = match extra_deadline {
        Some(deadline) => deadline.saturating_duration_since(tokio::time::Instant::now()),
        None => EXTRA_TUNNEL_MAX_WAIT,
    };
    if remaining.is_zero() {
        tracing::debug!(
            tunnel_index = idx + 2,
            "skipping extra SSH tunnel: setup deadline already elapsed"
        );
        return None;
    }
    let preparation = crate::PreparationContext::uncancelled(cleanup.clone())
        .with_control_directory_exclusions(exclusions.clone());
    let mut extra_session = None;
    if let Some((pinned_session, pinned_opts)) = pinned_candidate
        && !pinned_failed.load(std::sync::atomic::Ordering::Relaxed)
    {
        // bound speculative pinning so an unreachable internal NAT/VPC address or wrong
        // peer never starves the configured target fallback
        let pinned_budget = (remaining / 2).min(std::time::Duration::from_secs(2));
        extra_session = connect_and_verify_extra_session(
            pinned_session,
            *pinned_opts,
            expected_peer,
            &preparation,
            mux_semaphore,
            pinned_budget,
            idx + 2,
            "pinned",
        )
        .await;
        if extra_session.is_none() {
            pinned_failed.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let extra_session = if let Some(session) = extra_session {
        session
    } else {
        let fallback_remaining = match extra_deadline {
            Some(deadline) => deadline.saturating_duration_since(tokio::time::Instant::now()),
            None => EXTRA_TUNNEL_MAX_WAIT,
        };
        connect_and_verify_extra_session(
            base_session,
            base_options,
            expected_peer,
            &preparation,
            mux_semaphore,
            fallback_remaining,
            idx + 2,
            "configured",
        )
        .await?
    };
    let fwd_remaining = match extra_deadline {
        Some(deadline) => deadline.saturating_duration_since(tokio::time::Instant::now()),
        None => EXTRA_TUNNEL_MAX_WAIT,
    };
    if fwd_remaining.is_zero() {
        tracing::debug!(
            tunnel_index = idx + 2,
            "skipping extra SSH tunnel forward: setup deadline elapsed"
        );
        return None;
    }
    let control_path = extra_session.control_path();
    match tokio::time::timeout(fwd_remaining, async {
        let _permit = mux_semaphore
            .acquire()
            .await
            .context("extra SSH tunnel mux semaphore closed")?;
        let mut mux = MuxClient::connect(&control_path).await?;
        mux.open_forward(direction, target_data, address_family)
            .await
    })
    .await
    {
        Ok(Ok(addr)) => Some((extra_session, addr)),
        Ok(Err(error)) => {
            tracing::debug!(
                tunnel_index = idx + 2,
                "extra SSH tunnel port forward failed (degrading gracefully): {error:#}"
            );
            None
        }
        Err(_) => {
            tracing::debug!(
                tunnel_index = idx + 2,
                "extra SSH tunnel port forward timed out (degrading gracefully)"
            );
            None
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal coordinator fanning out extra data tunnels from borrowed session, pinned candidate, peer identity, deadline, and cleanup inputs"
)]
async fn open_extra_data_tunnels(
    direction: ForwardDirection,
    base_session: &crate::SshSession,
    base_options: crate::SshConnectOptions,
    pinned_candidate: Option<&(crate::SshSession, crate::SshConnectOptions)>,
    target_data: std::net::SocketAddr,
    address_family: SshAddressFamily,
    expected_peer: Option<&crate::protocol::PeerIdentity>,
    count: usize,
    deadline: Option<tokio::time::Instant>,
    cleanup: &crate::RemoteCleanup,
    local_operand_roots: &[std::path::PathBuf],
) -> Vec<(crate::ManagedSshSession, std::net::SocketAddr)> {
    use futures::stream::StreamExt as _;
    if count == 0 {
        return Vec::new();
    }
    let extra_cap = checked_deadline(EXTRA_TUNNEL_MAX_WAIT);
    let extra_deadline = match (deadline, extra_cap) {
        (Some(overall), Some(cap)) => Some(overall.min(cap)),
        (Some(overall), None) => Some(overall),
        (None, Some(cap)) => Some(cap),
        (None, None) => None,
    };
    let exclusions: std::sync::Arc<[std::path::PathBuf]> = local_operand_roots.to_vec().into();
    let pinned_failed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mux_semaphore =
        std::sync::Arc::new(tokio::sync::Semaphore::new(EXTRA_TUNNEL_MUX_CONCURRENCY));
    let mut results = Vec::with_capacity(count);
    let mut start_idx = 0;
    // when speculative pinning is present, probe it with a single tunnel first so an unreachable
    // or slow pinned address never triggers a parallel pinned+fallback burst against sshd's
    // `MaxStartups` limit.
    if pinned_candidate.is_some() {
        start_idx = 1;
        if let Some(first) = open_one_extra_data_tunnel(
            0,
            direction,
            base_session,
            base_options,
            pinned_candidate,
            &pinned_failed,
            target_data,
            address_family,
            expected_peer,
            extra_deadline,
            cleanup,
            &exclusions,
            &mux_semaphore,
        )
        .await
        {
            results.push(first);
        }
    }
    let pinned_for_rest = (!pinned_failed.load(std::sync::atomic::Ordering::Relaxed))
        .then(|| pinned_candidate.cloned())
        .flatten();
    let expected_peer = expected_peer.cloned();
    let stream = futures::stream::iter((start_idx..count).map(|idx| {
        let base_session = base_session.clone();
        let pinned_candidate = pinned_for_rest.clone();
        let expected_peer = expected_peer.clone();
        let cleanup = cleanup.clone();
        let exclusions = exclusions.clone();
        let pinned_failed = pinned_failed.clone();
        let mux_semaphore = mux_semaphore.clone();
        async move {
            open_one_extra_data_tunnel(
                idx,
                direction,
                &base_session,
                base_options,
                pinned_candidate.as_ref(),
                &pinned_failed,
                target_data,
                address_family,
                expected_peer.as_ref(),
                extra_deadline,
                &cleanup,
                &exclusions,
                &mux_semaphore,
            )
            .await
        }
    }))
    .buffer_unordered(EXTRA_TUNNEL_OPEN_CONCURRENCY);
    results.extend(stream.collect::<Vec<_>>().await.into_iter().flatten());
    results
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tokio::io::AsyncReadExt as _;

    async fn read_frame(stream: &mut tokio::net::UnixStream) -> Vec<u8> {
        let len = stream.read_u32().await.unwrap() as usize;
        assert!(len <= MAX_MUX_PACKET_LEN);
        let mut payload = vec![0; len];
        stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    // interpose on just the opening mux connection. Other connections (including rollback)
    // reach the same live OpenSSH master directly once the opening connection is accepted.
    #[cfg(target_os = "linux")]
    pub(crate) async fn hold_data_forward_reply(
        proxy: tokio::net::UnixListener,
        control_path: &std::path::Path,
        real_path: &std::path::Path,
    ) -> ([std::net::SocketAddr; 2], tokio::sync::oneshot::Sender<()>) {
        let (mut client, _) = tokio::net::UnixListener::accept(&proxy).await.unwrap();
        std::fs::rename(real_path, control_path).unwrap();
        let mut master = tokio::net::UnixStream::connect(control_path).await.unwrap();
        let hello = read_frame(&mut client).await;
        master.write_all(&frame_mux_payload(&hello)).await.unwrap();
        let hello = read_frame(&mut master).await;
        client.write_all(&frame_mux_payload(&hello)).await.unwrap();
        let mut listeners = Vec::new();
        loop {
            let request = read_frame(&mut client).await;
            master
                .write_all(&frame_mux_payload(&request))
                .await
                .unwrap();
            let reply = read_frame(&mut master).await;
            let mut cursor = request.as_slice();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_OPEN_FWD);
            let request_id = read_u32(&mut cursor).unwrap();
            let direction = read_u32(&mut cursor).unwrap();
            let ip = read_ssh_string(&mut cursor).unwrap().parse().unwrap();
            let requested = u16::try_from(read_u32(&mut cursor).unwrap()).unwrap();
            let port = match (direction, decode_fwd_reply(&reply, request_id).unwrap()) {
                (MUX_FWD_LOCAL, MuxFwdReply::Ok) => requested,
                (MUX_FWD_REMOTE, MuxFwdReply::RemotePort(port)) => port,
                other => panic!("unexpected OpenSSH forward reply: {other:?}"),
            };
            listeners.push(std::net::SocketAddr::new(ip, port));
            if listeners.len() == 2 {
                let (release, released) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    let (mut requests, mut replies) = client.into_split();
                    let (mut from_master, mut to_master) = master.into_split();
                    let _ = tokio::join!(tokio::io::copy(&mut requests, &mut to_master), async {
                        let _ = released.await;
                        replies.write_all(&frame_mux_payload(&reply)).await?;
                        tokio::io::copy(&mut from_master, &mut replies).await
                    },);
                });
                return (listeners.try_into().unwrap(), release);
            }
            client.write_all(&frame_mux_payload(&reply)).await.unwrap();
        }
    }

    #[test]
    fn parse_ssh_g_output_resolves_alias_fields_and_forward_agent() {
        let fallback = crate::SshSession {
            user: None,
            host: "prod-alias".to_owned(),
            port: None,
        };
        let output = "\
user deploy
hostname 10.20.30.40
port 2222
forwardagent yes
addressfamily inet6
stricthostkeychecking ask
proxyjump jump.internal
";
        let resolved = parse_ssh_g_output(output, &fallback).unwrap();
        assert_eq!(
            resolved,
            ResolvedSshConfig {
                original_host: "prod-alias".to_owned(),
                target: crate::protocol::SshTarget {
                    user: Some("deploy".to_owned()),
                    host: "10.20.30.40".to_owned(),
                    port: Some(2222),
                },
                forward_agent_enabled: true,
                address_family: SshAddressFamily::Inet6,
                strict_host_key_checking: SshStrictHostKeyChecking::Ask,
                proxy_jump: Some("jump.internal".to_owned()),
                proxy_command: None,
            }
        );
        assert_eq!(resolved.host_key_policy(), crate::HostKeyPolicy::AcceptNew);
    }

    #[test]
    fn parse_ssh_g_output_maps_strict_host_key_checking_to_tofu_or_honor_config() {
        let fallback = crate::SshSession {
            user: None,
            host: "host".to_owned(),
            port: None,
        };
        for (line, expected_mode, expected_policy) in [
            (
                "stricthostkeychecking ask\n",
                SshStrictHostKeyChecking::Ask,
                crate::HostKeyPolicy::AcceptNew,
            ),
            (
                "stricthostkeychecking true\n",
                SshStrictHostKeyChecking::Yes,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking yes\n",
                SshStrictHostKeyChecking::Yes,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking accept-new\n",
                SshStrictHostKeyChecking::AcceptNew,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking false\n",
                SshStrictHostKeyChecking::No,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking no\n",
                SshStrictHostKeyChecking::No,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking off\n",
                SshStrictHostKeyChecking::No,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "stricthostkeychecking future-strict-mode\n",
                SshStrictHostKeyChecking::Unknown,
                crate::HostKeyPolicy::HonorConfig,
            ),
            (
                "",
                SshStrictHostKeyChecking::Unknown,
                crate::HostKeyPolicy::HonorConfig,
            ),
        ] {
            let resolved = parse_ssh_g_output(line, &fallback).unwrap();
            assert_eq!(
                resolved.strict_host_key_checking, expected_mode,
                "unexpected parsed mode for {line:?}"
            );
            assert_eq!(
                resolved.host_key_policy(),
                expected_policy,
                "unexpected HostKeyPolicy for {line:?}"
            );
        }
    }

    #[test]
    fn resolved_ssh_config_same_endpoint_checks_effective_host_port_and_proxies() {
        let base = ResolvedSshConfig {
            original_host: "cluster".to_owned(),
            target: crate::protocol::SshTarget {
                user: Some("alice".to_owned()),
                host: "10.0.0.1".to_owned(),
                port: Some(22),
            },
            forward_agent_enabled: false,
            address_family: SshAddressFamily::Any,
            strict_host_key_checking: SshStrictHostKeyChecking::Ask,
            proxy_jump: None,
            proxy_command: None,
        };
        // same effective host/port with different user -> same endpoint
        let bob_same = ResolvedSshConfig {
            target: crate::protocol::SshTarget {
                user: Some("bob".to_owned()),
                host: "10.0.0.1".to_owned(),
                port: None,
            },
            ..base.clone()
        };
        assert!(base.same_endpoint(&bob_same));
        // different effective HostName (e.g. Match user rule) -> NOT same endpoint
        let bob_other_host = ResolvedSshConfig {
            target: crate::protocol::SshTarget {
                user: Some("bob".to_owned()),
                host: "10.0.0.2".to_owned(),
                port: Some(22),
            },
            ..base.clone()
        };
        assert!(!base.same_endpoint(&bob_other_host));
        // different effective Port -> NOT same endpoint
        let bob_other_port = ResolvedSshConfig {
            target: crate::protocol::SshTarget {
                user: Some("bob".to_owned()),
                host: "10.0.0.1".to_owned(),
                port: Some(2202),
            },
            ..base.clone()
        };
        assert!(!base.same_endpoint(&bob_other_port));
        // ProxyCommand with different user -> NOT same endpoint (%r may route differently)
        let alice_proxy = ResolvedSshConfig {
            proxy_command: Some("myproxy %r %h %p".to_owned()),
            ..base.clone()
        };
        let bob_proxy = ResolvedSshConfig {
            target: crate::protocol::SshTarget {
                user: Some("bob".to_owned()),
                ..base.target.clone()
            },
            proxy_command: Some("myproxy %r %h %p".to_owned()),
            ..base.clone()
        };
        assert!(!alice_proxy.same_endpoint(&bob_proxy));
        // ProxyCommand with %n/%k/%C and different original aliases -> NOT same endpoint even when
        // users and placeholder HostName match (e.g. wildcard SSM/IAP/bastion proxy stanzas)
        let alias_a = ResolvedSshConfig {
            original_host: "node-a".to_owned(),
            proxy_command: Some("router %n %p".to_owned()),
            ..base.clone()
        };
        let alias_b = ResolvedSshConfig {
            original_host: "node-b".to_owned(),
            proxy_command: Some("router %n %p".to_owned()),
            ..base.clone()
        };
        assert!(!alias_a.same_endpoint(&alias_b));
        // escaped literal %%n does not count as an unexpanded %n alias token
        let literal_pct_a = ResolvedSshConfig {
            original_host: "node-a".to_owned(),
            proxy_command: Some("router %%n %h %p".to_owned()),
            ..base.clone()
        };
        let literal_pct_b = ResolvedSshConfig {
            original_host: "node-b".to_owned(),
            proxy_command: Some("router %%n %h %p".to_owned()),
            ..base
        };
        assert!(literal_pct_a.same_endpoint(&literal_pct_b));
    }

    #[test]
    fn parse_ssh_g_output_recognizes_forward_agent_socket_path_and_no() {
        let fallback = crate::SshSession::local();
        let with_socket = "hostname 127.0.0.1\nuser alice\nport 22\nforwardagent /tmp/agent.sock\n";
        assert!(
            parse_ssh_g_output(with_socket, &fallback)
                .unwrap()
                .forward_agent_enabled
        );
        for disabled in [
            "hostname 127.0.0.1\nuser alice\nport 22\nforwardagent no\n",
            "hostname 127.0.0.1\nuser alice\nport 22\nforwardagent none\n",
            "hostname 127.0.0.1\nuser alice\nport 22\nforwardagent false\n",
        ] {
            assert!(
                !parse_ssh_g_output(disabled, &fallback)
                    .unwrap()
                    .forward_agent_enabled,
                "ForwardAgent disabled form should parse as false: {disabled:?}"
            );
        }
    }

    #[test]
    fn parse_ssh_g_output_falls_back_when_fields_missing() {
        let fallback = crate::SshSession {
            user: Some("bob".to_owned()),
            host: "[::1]".to_owned(),
            port: Some(2200),
        };
        let resolved = parse_ssh_g_output("", &fallback).unwrap();
        assert_eq!(
            resolved,
            ResolvedSshConfig {
                original_host: "::1".to_owned(),
                target: crate::protocol::SshTarget {
                    user: Some("bob".to_owned()),
                    host: "::1".to_owned(),
                    port: Some(2200),
                },
                forward_agent_enabled: false,
                address_family: SshAddressFamily::Any,
                strict_host_key_checking: SshStrictHostKeyChecking::Unknown,
                proxy_jump: None,
                proxy_command: None,
            }
        );
    }

    #[test]
    fn mux_hello_round_trip_ignores_server_extensions() {
        let mut payload = Vec::new();
        write_u32(&mut payload, MUX_MSG_HELLO);
        write_u32(&mut payload, SSHMUX_VER);
        write_ssh_string(&mut payload, b"ext-name");
        write_ssh_string(&mut payload, b"ext-val");
        assert_eq!(decode_hello_packet(&payload).unwrap(), SSHMUX_VER);
        let client_framed = encode_hello_packet();
        assert_eq!(client_framed.len(), 12);
        assert_eq!(
            decode_hello_packet(&client_framed[4..]).unwrap(),
            SSHMUX_VER
        );
    }

    #[test]
    fn mux_fwd_reply_decodes_ok_remote_port_and_errors() {
        let mut ok_payload = Vec::new();
        write_u32(&mut ok_payload, MUX_S_OK);
        write_u32(&mut ok_payload, 7);
        assert_eq!(decode_fwd_reply(&ok_payload, 7).unwrap(), MuxFwdReply::Ok);
        let mut port_payload = Vec::new();
        write_u32(&mut port_payload, MUX_S_REMOTE_PORT);
        write_u32(&mut port_payload, 8);
        write_u32(&mut port_payload, 41234);
        assert_eq!(
            decode_fwd_reply(&port_payload, 8).unwrap(),
            MuxFwdReply::RemotePort(41234)
        );
        let mut denied_payload = Vec::new();
        write_u32(&mut denied_payload, MUX_S_PERMISSION_DENIED);
        write_u32(&mut denied_payload, 9);
        write_ssh_string(&mut denied_payload, b"administratively prohibited");
        assert_eq!(
            decode_fwd_reply(&denied_payload, 9).unwrap(),
            MuxFwdReply::PermissionDenied("administratively prohibited".to_owned())
        );
        let mut fail_payload = Vec::new();
        write_u32(&mut fail_payload, MUX_S_FAILURE);
        write_u32(&mut fail_payload, 10);
        write_ssh_string(&mut fail_payload, b"port forwarding failed");
        assert_eq!(
            decode_fwd_reply(&fail_payload, 10).unwrap(),
            MuxFwdReply::Failure("port forwarding failed".to_owned())
        );
        // mismatched request id must fail
        assert!(decode_fwd_reply(&ok_payload, 99).is_err());
    }

    #[tokio::test]
    async fn mux_client_round_trips_remote_port_allocation_over_duplex() {
        let (client_io, mut server_io) = tokio::io::duplex(4096);
        let server = tokio::spawn(async move {
            // read client HELLO
            let mut len = [0u8; 4];
            server_io.read_exact(&mut len).await.unwrap();
            let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
            server_io.read_exact(&mut payload).await.unwrap();
            assert_eq!(decode_hello_packet(&payload).unwrap(), SSHMUX_VER);
            // send server HELLO
            server_io.write_all(&encode_hello_packet()).await.unwrap();
            // read MUX_C_OPEN_FWD
            server_io.read_exact(&mut len).await.unwrap();
            let mut req = vec![0u8; u32::from_be_bytes(len) as usize];
            server_io.read_exact(&mut req).await.unwrap();
            let mut cursor = req.as_slice();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_OPEN_FWD);
            let req_id = read_u32(&mut cursor).unwrap();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "127.0.0.1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 0);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "127.0.0.1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 54321);
            // reply with MUX_S_REMOTE_PORT
            let mut reply = Vec::new();
            write_u32(&mut reply, MUX_S_REMOTE_PORT);
            write_u32(&mut reply, req_id);
            write_u32(&mut reply, 39876);
            server_io
                .write_all(&frame_mux_payload(&reply))
                .await
                .unwrap();
            server_io.flush().await.unwrap();
        });
        let mut client = MuxClient::handshake(client_io).await.unwrap();
        let allocated = client
            .open_remote_forward(
                "127.0.0.1:54321".parse().unwrap(),
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            )
            .await
            .unwrap();
        assert_eq!(
            allocated,
            "127.0.0.1:39876".parse::<std::net::SocketAddr>().unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mux_client_round_trips_ipv6_remote_open_and_port_zero_close() {
        let (client_io, mut server_io) = tokio::io::duplex(4096);
        let server = tokio::spawn(async move {
            let mut len = [0u8; 4];
            server_io.read_exact(&mut len).await.unwrap();
            let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
            server_io.read_exact(&mut payload).await.unwrap();
            server_io.write_all(&encode_hello_packet()).await.unwrap();
            // open -R ::1:0:[::1]:54321
            server_io.read_exact(&mut len).await.unwrap();
            let mut req = vec![0u8; u32::from_be_bytes(len) as usize];
            server_io.read_exact(&mut req).await.unwrap();
            let mut cursor = req.as_slice();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_OPEN_FWD);
            let req_id = read_u32(&mut cursor).unwrap();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "::1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 0);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "::1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 54321);
            let mut reply = Vec::new();
            write_u32(&mut reply, MUX_S_REMOTE_PORT);
            write_u32(&mut reply, req_id);
            write_u32(&mut reply, 44321);
            server_io
                .write_all(&frame_mux_payload(&reply))
                .await
                .unwrap();
            // close -R ::1:0:[::1]:54321 (must send original port 0, not 44321)
            server_io.read_exact(&mut len).await.unwrap();
            let mut close_req = vec![0u8; u32::from_be_bytes(len) as usize];
            server_io.read_exact(&mut close_req).await.unwrap();
            let mut cursor = close_req.as_slice();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_CLOSE_FWD);
            let close_id = read_u32(&mut cursor).unwrap();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "::1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 0);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "::1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 54321);
            let mut ok = Vec::new();
            write_u32(&mut ok, MUX_S_OK);
            write_u32(&mut ok, close_id);
            server_io.write_all(&frame_mux_payload(&ok)).await.unwrap();
            server_io.flush().await.unwrap();
        });
        let target: std::net::SocketAddr = "[::1]:54321".parse().unwrap();
        let mut client = MuxClient::handshake(client_io).await.unwrap();
        let allocated = client
            .open_forward(ForwardDirection::Remote, target, SshAddressFamily::Inet6)
            .await
            .unwrap();
        assert_eq!(
            allocated,
            "[::1]:44321".parse::<std::net::SocketAddr>().unwrap()
        );
        let forward = client.opened.pop().unwrap();
        client.close_forward(forward).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mux_client_remote_forward_falls_back_to_alternate_loopback_while_local_honors_family()
    {
        // local (-L) forwards honor the client's AddressFamily strictly (only `any` falls back).
        assert_eq!(
            SshAddressFamily::Any.fallback_loopback_ip_for(ForwardDirection::Local),
            Some(std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST))
        );
        assert_eq!(
            SshAddressFamily::Inet.fallback_loopback_ip_for(ForwardDirection::Local),
            None
        );
        assert_eq!(
            SshAddressFamily::Inet6.fallback_loopback_ip_for(ForwardDirection::Local),
            None
        );
        // remote (-R) forwards try the preferred ingress family first and fall back to the other
        // literal loopback once if the server rejects it (e.g. PermitListen 127.0.0.1:* on IPv6
        // or PermitListen [::1]:* on IPv4).
        for (preferred_af, first_expected, fallback_expected, expected_addr) in [
            (
                SshAddressFamily::Inet6,
                "::1",
                "127.0.0.1",
                "127.0.0.1:44111",
            ),
            (SshAddressFamily::Inet, "127.0.0.1", "::1", "[::1]:44222"),
        ] {
            let (client_io, mut server_io) = tokio::io::duplex(4096);
            let allocated_port = expected_addr
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .port();
            let server = tokio::spawn(async move {
                let mut len = [0u8; 4];
                server_io.read_exact(&mut len).await.unwrap();
                let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
                server_io.read_exact(&mut payload).await.unwrap();
                server_io.write_all(&encode_hello_packet()).await.unwrap();
                // 1st attempt on preferred loopback: server rejects (e.g. PermitListen).
                server_io.read_exact(&mut len).await.unwrap();
                let mut req1 = vec![0u8; u32::from_be_bytes(len) as usize];
                server_io.read_exact(&mut req1).await.unwrap();
                let mut cursor = req1.as_slice();
                assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_OPEN_FWD);
                let req1_id = read_u32(&mut cursor).unwrap();
                assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
                assert_eq!(read_ssh_string(&mut cursor).unwrap(), first_expected);
                let mut fail = Vec::new();
                write_u32(&mut fail, MUX_S_FAILURE);
                write_u32(&mut fail, req1_id);
                write_ssh_string(
                    &mut fail,
                    b"remote port forwarding failed for listen port 0",
                );
                server_io
                    .write_all(&frame_mux_payload(&fail))
                    .await
                    .unwrap();
                server_io.flush().await.unwrap();
                // 2nd attempt on alternate literal loopback: server accepts.
                server_io.read_exact(&mut len).await.unwrap();
                let mut req2 = vec![0u8; u32::from_be_bytes(len) as usize];
                server_io.read_exact(&mut req2).await.unwrap();
                let mut cursor = req2.as_slice();
                assert_eq!(read_u32(&mut cursor).unwrap(), MUX_C_OPEN_FWD);
                let req2_id = read_u32(&mut cursor).unwrap();
                assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
                assert_eq!(read_ssh_string(&mut cursor).unwrap(), fallback_expected);
                let mut ok = Vec::new();
                write_u32(&mut ok, MUX_S_REMOTE_PORT);
                write_u32(&mut ok, req2_id);
                write_u32(&mut ok, u32::from(allocated_port));
                server_io.write_all(&frame_mux_payload(&ok)).await.unwrap();
                server_io.flush().await.unwrap();
            });
            let target: std::net::SocketAddr = "127.0.0.1:54321".parse().unwrap();
            let mut client = MuxClient::handshake(client_io).await.unwrap();
            let allocated = client
                .open_forward(ForwardDirection::Remote, target, preferred_af)
                .await
                .unwrap();
            assert_eq!(
                allocated,
                expected_addr.parse::<std::net::SocketAddr>().unwrap()
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn open_primary_forwards_rolls_back_control_forward_on_data_timeout_over_fresh_mux() {
        async fn accept_mux(listener: &tokio::net::UnixListener) -> tokio::net::UnixStream {
            let (mut stream, _) = tokio::net::UnixListener::accept(listener).await.unwrap();
            assert_eq!(
                decode_hello_packet(&read_frame(&mut stream).await).unwrap(),
                SSHMUX_VER
            );
            stream.write_all(&encode_hello_packet()).await.unwrap();
            stream
        }
        async fn expect_request(
            stream: &mut tokio::net::UnixStream,
            kind: u32,
            target: u32,
        ) -> u32 {
            let frame = read_frame(stream).await;
            let mut cursor = frame.as_slice();
            assert_eq!(read_u32(&mut cursor).unwrap(), kind);
            let id = read_u32(&mut cursor).unwrap();
            assert_eq!(read_u32(&mut cursor).unwrap(), MUX_FWD_REMOTE);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "127.0.0.1");
            assert_eq!(read_u32(&mut cursor).unwrap(), 0);
            assert_eq!(read_ssh_string(&mut cursor).unwrap(), "127.0.0.1");
            assert_eq!(read_u32(&mut cursor).unwrap(), target);
            id
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("master");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let mut opening = accept_mux(&listener).await;
            let id = expect_request(&mut opening, MUX_C_OPEN_FWD, 50001).await;
            let reply = [
                MUX_S_REMOTE_PORT.to_be_bytes(),
                id.to_be_bytes(),
                41111u32.to_be_bytes(),
            ]
            .concat();
            opening.write_all(&frame_mux_payload(&reply)).await.unwrap();
            let id = expect_request(&mut opening, MUX_C_OPEN_FWD, 50002).await;
            let reply = [
                MUX_S_REMOTE_PORT.to_be_bytes(),
                id.to_be_bytes(),
                42222u32.to_be_bytes(),
            ]
            .concat();
            let frame = frame_mux_payload(&reply);
            // timeout after the decoder has consumed the length and part of the data reply
            opening.write_all(&frame[..6]).await.unwrap();
            let mut rollback = accept_mux(&listener).await;
            let id = expect_request(&mut rollback, MUX_C_CLOSE_FWD, 50001).await;
            let ok = [MUX_S_OK.to_be_bytes(), id.to_be_bytes()].concat();
            rollback.write_all(&frame_mux_payload(&ok)).await.unwrap();
            let id = expect_request(&mut opening, MUX_C_CLOSE_FWD, 50002).await;
            opening.write_all(&frame[6..]).await.unwrap();
            let ok = [MUX_S_OK.to_be_bytes(), id.to_be_bytes()].concat();
            opening.write_all(&frame_mux_payload(&ok)).await.unwrap();
        });
        let cleanup = crate::RemoteCleanup::new().unwrap();
        let lease = PrimaryForwardLock::default();
        let err = open_primary_forwards_with_timeout(
            &path,
            ForwardDirection::Remote,
            "127.0.0.1:50001".parse().unwrap(),
            Some("127.0.0.1:50002".parse().unwrap()),
            SshAddressFamily::Any,
            std::time::Duration::from_millis(150),
            Some((&cleanup, lease.clone())),
        )
        .await
        .err()
        .expect("stalled data forward must time out");
        assert!(
            format!("{err:#}").contains("timed out opening SSH port forwards"),
            "unexpected timeout error: {err:#}"
        );
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            server.await.unwrap();
            assert!(
                *lease.lock().await == PrimaryForwardStatus::Ready,
                "rollback must decode both acknowledgements after the fragmented reply"
            );
        })
        .await
        .expect("rollback must finish on both mux connections");
        cleanup.finish();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resolve_ssh_config_rejects_truncated_stdout() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let fake_ssh = dir.path().join("fake-ssh");
        // emit > DIAGNOSTIC_CAPTURE_LIMIT (64 KiB) of output so lines 1..4 would be truncated
        std::fs::write(
            &fake_ssh,
            "#!/bin/sh\nprintf 'hostname 10.0.0.5\\n'\ndd if=/dev/zero bs=70000 count=1 2>/dev/null | tr '\\000' 'a'\nprintf '\\n'\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_ssh, std::fs::Permissions::from_mode(0o755)).unwrap();
        let cleanup = crate::RemoteCleanup::new().unwrap();
        let err = resolve_ssh_config_with_program(
            &crate::SshSession::local(),
            None,
            &fake_ssh,
            std::time::Duration::from_secs(5),
            &cleanup,
        )
        .await
        .expect_err("truncated ssh -G stdout must fail closed");
        assert!(
            format!("{err:#}").contains("exceeded the"),
            "unexpected truncation error: {err:#}"
        );
        cleanup.finish();
    }

    #[test]
    fn format_tunnel_summary_reports_single_parallel_and_degraded_counts() {
        let make = |active_data: usize, requested: usize| SshTunnelSet {
            control_addr: "127.0.0.1:40000".parse().unwrap(),
            data_addrs: (0..active_data)
                .map(|i| {
                    std::net::SocketAddr::from((
                        std::net::Ipv4Addr::LOCALHOST,
                        40001 + u16::try_from(i).unwrap(),
                    ))
                })
                .collect(),
            requested_tunnels: requested,
            primary_forwards: None,
            owned_sessions: Vec::new(),
        };
        assert_eq!(make(0, 1).format_tunnel_summary(), "1 tunnel");
        assert_eq!(make(1, 1).format_tunnel_summary(), "1 tunnel");
        assert_eq!(make(4, 4).format_tunnel_summary(), "4 parallel tunnels");
        assert_eq!(
            make(1, 4).format_tunnel_summary(),
            "1 of 4 requested parallel tunnels"
        );
        assert_eq!(
            make(2, 4).format_tunnel_summary(),
            "2 of 4 requested parallel tunnels"
        );
    }
}
