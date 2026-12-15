//! Shared RAII FUSE fault-injection harness backed by `common/examples/rcp_test_fuse.rs`.
//!
//! Any workspace crate can include this module with `#[path = "..."]` to spin up per-test
//! unprivileged FUSE mounts (or privileged mounts when `RCP_TEST_FUSE_SUDO=1`) with deterministic
//! per-opcode fault rules and positive hit assertions via the JSONL fault log.

#![allow(
    dead_code,
    reason = "shared test support module included across integration tests that use different subsets of helpers"
)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Action executed by `rcp_test_fuse` when a [`FaultRule`] matches an incoming FUSE request.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum FaultAction {
    /// Fail the FUSE operation immediately with `-errno`.
    Errno { errno: i32 },
    /// Cap a `read` or `write` operation to at most `max_bytes` bytes (short I/O).
    ShortIo { max_bytes: u32 },
    /// Record the matching FUSE call in the fault log without failing or modifying it.
    Observe,
}

/// Declarative fault rule serialized to `rcp_test_fuse --faults-file`.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct FaultRule {
    op: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path_suffix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    path_prefix: Option<String>,
    writable_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    min_offset: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    setattr_kind: Option<String>,
    skip: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    count: Option<u64>,
    action: FaultAction,
}

impl FaultRule {
    /// Return `-errno` whenever `op` matches.
    pub(crate) fn errno(op: impl Into<String>, errno: i32) -> Self {
        Self {
            op: op.into(),
            path: None,
            path_suffix: None,
            path_prefix: None,
            writable_only: false,
            min_offset: None,
            setattr_kind: None,
            skip: 0,
            count: None,
            action: FaultAction::Errno { errno },
        }
    }

    /// Cap `read` or `write` length to at most `max_bytes`.
    pub(crate) fn short_io(op: impl Into<String>, max_bytes: u32) -> Self {
        Self {
            op: op.into(),
            path: None,
            path_suffix: None,
            path_prefix: None,
            writable_only: false,
            min_offset: None,
            setattr_kind: None,
            skip: 0,
            count: None,
            action: FaultAction::ShortIo { max_bytes },
        }
    }

    /// Observe matching calls in the fault log without injecting an error or short I/O.
    pub(crate) fn observe(op: impl Into<String>) -> Self {
        Self {
            op: op.into(),
            path: None,
            path_suffix: None,
            path_prefix: None,
            writable_only: false,
            min_offset: None,
            setattr_kind: None,
            skip: 0,
            count: None,
            action: FaultAction::Observe,
        }
    }

    /// Match only this exact relative path inside the mount (e.g. `"dst/file.bin"`).
    pub(crate) fn path(mut self, path: impl Into<String>) -> Self {
        self.path = Some(path.into());
        self
    }

    /// Match relative paths ending with `suffix`.
    pub(crate) fn path_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.path_suffix = Some(suffix.into());
        self
    }

    /// Match relative paths starting with `prefix`.
    pub(crate) fn path_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.path_prefix = Some(prefix.into());
        self
    }

    /// Match only file descriptors opened for writing (`O_WRONLY` / `O_RDWR`).
    pub(crate) fn writable_only(mut self) -> Self {
        self.writable_only = true;
        self
    }

    /// Match only `read` / `write` / `readdir` requests with `offset >= min_offset`.
    pub(crate) fn min_offset(mut self, min_offset: u64) -> Self {
        self.min_offset = Some(min_offset);
        self
    }

    /// For `setattr`, match only calls setting `"owner"`, `"mode"`, `"time"`, or `"size"`.
    pub(crate) fn setattr_kind(mut self, kind: impl Into<String>) -> Self {
        self.setattr_kind = Some(kind.into());
        self
    }

    /// Allow the first `skip` matching calls to succeed before triggering.
    pub(crate) fn skip(mut self, skip: u64) -> Self {
        self.skip = skip;
        self
    }

    /// Trigger at most `count` times after `skip`.
    pub(crate) fn count(mut self, count: u64) -> Self {
        self.count = Some(count);
        self
    }
}

/// One triggered fault event recorded by `rcp_test_fuse --fault-log`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct FaultHit {
    pub(crate) rule_index: usize,
    pub(crate) op: String,
    pub(crate) path: String,
    pub(crate) offset: u64,
    #[serde(default)]
    pub(crate) errno: Option<i32>,
    #[serde(default)]
    pub(crate) short_io: Option<u32>,
}

/// Builder for a disposable per-test fault-injecting FUSE mount.
#[expect(
    clippy::struct_excessive_bools,
    reason = "builder mirrors independent FUSE mount option flags"
)]
pub(crate) struct FaultFuseBuilder {
    rules: Vec<FaultRule>,
    direct_io: bool,
    nonseekable: bool,
    no_seek_data: bool,
    no_xattr: bool,
    dt_unknown: bool,
    compressed_blocks: bool,
}

impl Default for FaultFuseBuilder {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            // direct_io prevents kernel page-cache coalescing from hiding exact offsets / short I/O
            direct_io: true,
            nonseekable: false,
            no_seek_data: false,
            no_xattr: false,
            dt_unknown: false,
            compressed_blocks: false,
        }
    }
}

impl FaultFuseBuilder {
    /// Append a fault-injection rule evaluated in order.
    pub(crate) fn rule(mut self, rule: FaultRule) -> Self {
        self.rules.push(rule);
        self
    }

    /// Enable or disable `FOPEN_DIRECT_IO` on file opens/creates (enabled by default).
    pub(crate) fn direct_io(mut self, enabled: bool) -> Self {
        self.direct_io = enabled;
        self
    }

    /// Enable `FOPEN_NONSEEKABLE` on directories (`--nonseekable`).
    pub(crate) fn nonseekable(mut self, enabled: bool) -> Self {
        self.nonseekable = enabled;
        self
    }

    /// Disable `SEEK_DATA`/`SEEK_HOLE` and `copy_file_range` (`--no-seek-data`).
    pub(crate) fn no_seek_data(mut self, enabled: bool) -> Self {
        self.no_seek_data = enabled;
        self
    }

    /// Disable xattr/ACL support (`--no-xattr`).
    pub(crate) fn no_xattr(mut self, enabled: bool) -> Self {
        self.no_xattr = enabled;
        self
    }

    /// Force `DT_UNKNOWN` in `readdir` (`--dt-unknown`).
    pub(crate) fn dt_unknown(mut self, enabled: bool) -> Self {
        self.dt_unknown = enabled;
        self
    }

    /// Report compressed `st_blocks` (`< size / 512`) on regular files (`--compressed-blocks`).
    pub(crate) fn compressed_blocks(mut self, enabled: bool) -> Self {
        self.compressed_blocks = enabled;
        self
    }

    /// Start `rcp_test_fuse` and block until the mount is ready.
    pub(crate) fn mount(self) -> anyhow::Result<FaultFuseMount> {
        let bin = resolve_fuse_binary()?;
        let use_sudo = std::env::var("RCP_TEST_FUSE_SUDO").ok().as_deref() == Some("1");
        let temp = tempfile::Builder::new()
            .prefix("rcp-fuse-fault.")
            .tempdir()?;
        let backing = temp.path().join("backing");
        let mount = temp.path().join("mount");
        std::fs::create_dir(&backing)?;
        std::fs::create_dir(&mount)?;
        let faults_file = temp.path().join("faults.json");
        let fault_log = temp.path().join("faults.jsonl");
        let ready_file = temp.path().join("fuse.ready");
        let log_path = temp.path().join("fuse.log");
        std::fs::write(&faults_file, serde_json::to_vec_pretty(&self.rules)?)?;
        let log_stdout = std::fs::File::create(&log_path)?;
        let log_stderr = log_stdout.try_clone()?;
        let mut cmd = if use_sudo {
            // SAFETY: `getuid` has no preconditions and is always safe to call
            let uid = unsafe { libc::getuid() };
            // SAFETY: `getgid` has no preconditions and is always safe to call
            let gid = unsafe { libc::getgid() };
            let mut c = Command::new("sudo");
            c.args(["-n"])
                .arg(&bin)
                .args(["--uid", &uid.to_string(), "--gid", &gid.to_string()]);
            c
        } else {
            Command::new(&bin)
        };
        cmd.arg("--backing")
            .arg(&backing)
            .arg("--mount")
            .arg(&mount)
            .arg("--ready-file")
            .arg(&ready_file)
            .arg("--faults-file")
            .arg(&faults_file)
            .arg("--fault-log")
            .arg(&fault_log);
        if self.direct_io {
            cmd.arg("--direct-io");
        }
        if self.nonseekable {
            cmd.arg("--nonseekable");
        }
        if self.no_seek_data {
            cmd.arg("--no-seek-data");
        }
        if self.no_xattr {
            cmd.arg("--no-xattr");
        }
        if self.dt_unknown {
            cmd.arg("--dt-unknown");
        }
        if self.compressed_blocks {
            cmd.arg("--compressed-blocks");
        }
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_stdout))
            .stderr(Stdio::from(log_stderr))
            .spawn()?;
        // construct the RAII guard before awaiting readiness so any early exit or timeout still
        // unmounts a partially mounted FUSE endpoint and reaps the child without leaking
        let mut handle = FaultFuseMount {
            temp,
            backing,
            mount,
            fault_log,
            use_sudo,
            child: Some(child),
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready_file.exists() {
            if let Some(status) = handle.child.as_mut().expect("child live").try_wait()? {
                handle.child = None;
                let daemon_log = std::fs::read_to_string(&log_path).unwrap_or_default();
                anyhow::bail!(
                    "rcp_test_fuse exited early with {status} before becoming ready:\n{daemon_log}"
                );
            }
            if Instant::now() >= deadline {
                let daemon_log = std::fs::read_to_string(&log_path).unwrap_or_default();
                anyhow::bail!("timed out waiting for rcp_test_fuse readiness:\n{daemon_log}");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(handle)
    }
}

/// Live disposable FUSE mount with fault injection; unmounted and reaped automatically on drop.
pub(crate) struct FaultFuseMount {
    temp: tempfile::TempDir,
    backing: PathBuf,
    mount: PathBuf,
    fault_log: PathBuf,
    use_sudo: bool,
    child: Option<Child>,
}

impl FaultFuseMount {
    /// Start configuring a new disposable FUSE mount.
    pub(crate) fn builder() -> FaultFuseBuilder {
        FaultFuseBuilder::default()
    }

    /// Mounted FUSE root path (operations through here trigger fault rules).
    pub(crate) fn path(&self) -> &Path {
        &self.mount
    }

    /// Underlying backing directory (bypasses FUSE for fixture setup and post-fault verification).
    pub(crate) fn backing(&self) -> &Path {
        &self.backing
    }

    /// Read all fault hits logged so far by the FUSE daemon.
    pub(crate) fn fault_hits(&self) -> Vec<FaultHit> {
        let Ok(raw) = std::fs::read_to_string(&self.fault_log) else {
            return Vec::new();
        };
        raw.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                serde_json::from_str::<FaultHit>(line)
                    .unwrap_or_else(|err| panic!("invalid fault log line {line:?}: {err}"))
            })
            .collect()
    }

    /// Assert that at least one rule fired `op` with `errno`.
    pub(crate) fn assert_errno_hit(&self, op: &str, errno: i32) {
        let hits = self.fault_hits();
        assert!(
            hits.iter()
                .any(|hit| hit.op == op && hit.errno == Some(errno)),
            "expected FUSE fault hit op={op:?} errno={errno}, observed hits: {hits:?}"
        );
    }

    /// Assert that at least one rule fired a `ShortIo` cap on `op`.
    pub(crate) fn assert_short_io_hit(&self, op: &str) {
        let hits = self.fault_hits();
        assert!(
            hits.iter()
                .any(|hit| hit.op == op && hit.short_io.is_some()),
            "expected FUSE short-IO hit on op={op:?}, observed hits: {hits:?}"
        );
    }

    /// Assert that `op` was observed on `path` at least once.
    pub(crate) fn assert_observed(&self, op: &str, path: &str) {
        let hits = self.fault_hits();
        assert!(
            hits.iter()
                .any(|hit| hit.op == op && hit.path == path && hit.errno.is_none()),
            "expected FUSE observe hit op={op:?} path={path:?}, observed hits: {hits:?}"
        );
    }

    /// Assert that `op` was never observed on `path`.
    pub(crate) fn assert_not_observed(&self, op: &str, path: &str) {
        let hits = self.fault_hits();
        assert!(
            !hits.iter().any(|hit| hit.op == op && hit.path == path),
            "expected zero FUSE hits for op={op:?} path={path:?}, observed hits: {hits:?}"
        );
    }

    fn unmount(&self) {
        let run_umount = |lazy: bool| -> bool {
            let mut cmd = if self.use_sudo {
                let mut c = Command::new("sudo");
                c.arg("-n").arg("umount");
                if lazy {
                    c.arg("-l");
                }
                c.arg(&self.mount);
                c
            } else {
                let helper = if command_exists("fusermount3") {
                    "fusermount3"
                } else {
                    "fusermount"
                };
                let mut c = Command::new(helper);
                if lazy {
                    c.args(["-u", "-z"]);
                } else {
                    c.arg("-u");
                }
                c.arg(&self.mount);
                c
            };
            cmd.stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
        };
        for _ in 0..10 {
            if run_umount(false) {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let _ = run_umount(true);
    }
}

impl Drop for FaultFuseMount {
    fn drop(&mut self) {
        self.unmount();
        if let Some(mut child) = self.child.take() {
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                if Instant::now() >= deadline {
                    terminate_child(&mut child, self.use_sudo);
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        // ensure any read-only dirs created by tests inside backing can be removed cleanly
        // without recursing into the FUSE mountpoint itself
        let _ = Command::new("chmod")
            .args(["-R", "u+rwx"])
            .arg(&self.backing)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn terminate_child(child: &mut Child, use_sudo: bool) {
    if use_sudo {
        let _ = Command::new("sudo")
            .args(["-n", "kill", "-KILL", &child.id().to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else {
        let _ = child.kill();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn command_exists(name: &str) -> bool {
    Command::new(name)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok()
}

fn resolve_fuse_binary() -> anyhow::Result<PathBuf> {
    if let Some(path) = std::env::var_os("RCP_TEST_FUSE_BIN").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(path);
        anyhow::ensure!(
            p.is_file(),
            "RCP_TEST_FUSE_BIN points to missing binary: {}",
            p.display()
        );
        return Ok(p);
    }
    let exe = std::env::current_exe()?;
    if let Some(profile_dir) = exe.parent().and_then(Path::parent) {
        let candidate = profile_dir.join("examples").join("rcp_test_fuse");
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    anyhow::bail!(
        "rcp_test_fuse binary not found; build it with `./scripts/cargo-host.sh build -p rcp-tools-common --example rcp_test_fuse` or run `just test-fuse-faults`"
    )
}
