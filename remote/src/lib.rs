//! Remote copy protocol and networking for distributed file operations
//!
//! This crate provides the networking layer and protocol definitions for remote file copying in the RCP tools suite.
//! It enables efficient distributed copying between remote hosts using SSH for orchestration and master↔daemon communication, and TCP for high-throughput source↔destination data transfer.
//!
//! # Overview
//!
//! The remote copy system uses a three-node architecture:
//!
//! ```text
//! Master (rcp)
//! ├── SSH stdio ↔ Source Host (rcpd) (control + tracing)
//! │   └── TCP Server ← Destination (control + data)
//! └── SSH stdio ↔ Destination Host (rcpd) (control + tracing)
//!     └── TCP Client → Source (control + data)
//! ```
//!
//! ## Connection Flow
//!
//! 1. **Initialization**: Master starts `rcpd` processes on source and destination via SSH
//! 2. **Control & Tracing Channel**: Master exchanges framed control messages and receives
//!    tracing/progress updates over each `rcpd`'s SSH `stdin`/`stdout` pipes
//! 3. **Address Exchange**: Source starts TCP listeners and sends addresses to Master
//! 4. **Direct Connection**: Master forwards addresses to Destination, which connects to Source
//! 5. **Data Transfer**: Files flow directly from Source to Destination (not through Master)
//!
//! This design ensures efficient data transfer while allowing the Master to coordinate operations and monitor progress without opening TCP ports back to the Master.
//!
//! # Key Components
//!
//! ## SSH Session Management
//!
//! An [`SshSession`] names a remote host (user, host, port). A connection to it is an OpenSSH
//! multiplex master that this process keeps as its own child, and remote commands, the `rcpd` daemon
//! included, run as channels of it. `ManagedSshSession` is that connection, and its comment says who
//! owns the process at each moment of its life. [`RemoteCleanup`] ends it, off the async runtime and
//! within a time limit.
//!
//! ## TCP Networking
//!
//! TCP provides high-throughput bulk data transfer between source and destination with:
//! - Connection pooling for parallel file transfers
//! - Configurable buffer sizes for different network profiles
//! - Length-delimited message framing for control messages
//!
//! Key functions:
//! - [`create_tcp_control_listener`] - Create TCP listener for control connections
//! - [`create_tcp_data_listener`] - Create TCP listener for data connections
//! - [`connect_tcp_control`] - Connect to a TCP control server
//! - [`get_tcp_listener_addr`] - Get externally-routable address of a listener
//! - `configure_tcp_socket` - The one place the standard socket options are set
//!
//! ## Port Range Configuration
//!
//! The [`port_ranges`] module allows restricting TCP to specific port ranges, useful for firewall-restricted environments:
//!
//! ```rust,no_run
//! # async fn example() -> anyhow::Result<()> {
//! let config = remote::TcpConfig {
//!     port_ranges: Some("8000-8999".to_string()),
//!     ..remote::TcpConfig::default()
//! };
//! let listener = remote::create_tcp_control_listener(&config, None).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Protocol Messages
//!
//! The [`protocol`] module defines the message types exchanged between nodes:
//! - `MasterToRcpd` / `MasterHello` - Master → rcpd configuration and heartbeats over SSH stdin
//! - `RcpdToMaster` / `SourceMasterHello` / `RcpdResult` - rcpd → Master replies and tracing over SSH stdout
//!
//! ## Stream Communication
//!
//! The [`streams`] module provides high-level abstractions over async byte streams:
//! - [`streams::SendStream`] / [`streams::RecvStream`] for framed message passing
//! - Length-bounded file payload transfers that preserve subsequent message boundaries
//! - Object serialization/deserialization using bitcode
//!
//! ## Master↔Daemon SSH Stdio Framing
//!
//! The [`stdio`] module handles binary framing, multiplexing, and keepalive heartbeats over each
//! `rcpd` process's SSH `stdin`/`stdout` pipes.
//!
//! ## Remote Tracing
//!
//! The [`tracelog`] module enables distributed logging and progress tracking:
//! - Forward tracing events from remote `rcpd` processes to Master over SSH stdout
//! - Aggregate progress information across multiple remote operations
//! - Display unified progress for distributed operations
//!
//! # Security Model
//!
//! The remote copy system provides multiple security layers:
//!
//! - **SSH Authentication & Transport**: Master↔rcpd control and tracing run inside the authenticated, encrypted SSH exec channel
//! - **TLS Encryption**: Source↔Destination TCP connections are encrypted with TLS 1.3 by default
//! - **Certificate Pinning**: Self-signed certificates with fingerprint verification
//! - **Mutual Authentication**: Source↔Destination connections use mutual TLS
//!
//! **How it works**:
//! 1. Each rcpd generates an ephemeral self-signed certificate
//! 2. rcpd outputs its certificate fingerprint in `RCP_READY` on stderr (read by master over the trusted SSH channel)
//! 3. Master exchanges fingerprints over SSH stdin to enable Source↔Destination mutual TLS authentication
//!
//! Use `--no-encryption` to disable Source↔Destination TLS for trusted networks where performance is critical (Master↔rcpd remains encrypted by SSH).
//!
//! # Network Troubleshooting
//!
//! Common failure scenarios:
//!
//! - **SSH Connection Fails**: Host unreachable or authentication failure
//! - **Destination Cannot Connect to Source**: Firewall blocks direct TCP; use `--port-ranges` to specify allowed ports
//!
//! # Module Organization
//!
//! - [`port_ranges`] - Port range parsing and socket binding
//! - [`protocol`] - Protocol message definitions and serialization
//! - [`ssh_tunnel`] - OpenSSH mux v4 port forwarding (`-L`/`-R`) and `ssh -G` config resolution
//! - [`stdio`] - Master↔rcpd SSH stdio framing, demultiplexing, and heartbeats
//! - [`streams`] - Async stream wrappers with typed message passing
//! - [`tls`] - TLS certificate generation and configuration
//! - [`tracelog`] - Remote tracing and progress aggregation
//! - [`transport`] - Pluggable control/data transport abstraction over configured TCP

#[cfg(not(tokio_unstable))]
compile_error!("tokio_unstable cfg must be enabled; see .cargo/config.toml");

use anyhow::{Context, anyhow};
use tracing::instrument;

#[cfg(test)]
const DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
const FAILED_RCPD_REAP_GRACE: std::time::Duration = std::time::Duration::from_secs(2);
const RCPD_OUTPUT_DRAIN_GRACE: std::time::Duration = std::time::Duration::from_secs(2);
const REMOTE_CLEANUP_GRACE: std::time::Duration = std::time::Duration::from_secs(3);
const CLEANUP_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);
pub(crate) const DIAGNOSTIC_CAPTURE_LIMIT: usize = 64 * 1024;
const RCPD_STARTUP_RECORD_LIMIT: usize = 64 * 1024;
pub(crate) const RCPD_PATH_DISCOVERY_SCRIPT: &str = "command -v \"$1\"";

std::thread_local! {
    static ACTIVE_REMOTE_CLEANUP_SCOPES: std::cell::RefCell<Vec<ActiveCleanupScope>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

#[derive(Clone)]
struct ActiveCleanupScope {
    scope_id: usize,
    budget: CleanupBudget,
}

struct CleanupWorkers {
    owners: usize,
    pending: usize,
    threads: Vec<std::thread::JoinHandle<()>>,
    next_job_id: u64,
    finalizations: Vec<CleanupFinalization>,
}

impl Default for CleanupWorkers {
    fn default() -> Self {
        Self {
            owners: 1,
            pending: 0,
            threads: Vec::new(),
            next_job_id: 0,
            finalizations: Vec::new(),
        }
    }
}

impl CleanupWorkers {
    fn allocate_job_id(&mut self) -> u64 {
        let job_id = self.next_job_id;
        self.next_job_id = self
            .next_job_id
            .checked_add(1)
            .expect("cleanup job id overflow");
        job_id
    }
}

struct CleanupFinalization {
    cutoff_job_id: u64,
    deadline: std::time::Instant,
}

#[cfg(test)]
type SpawnReplyTestHook = Box<dyn FnOnce(&std::path::Path) + Send>;

#[derive(Default)]
struct CleanupState {
    workers: std::sync::Mutex<CleanupWorkers>,
    changed: std::sync::Condvar,
    supervisor: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    #[cfg(test)]
    spawn_reply_hook: std::sync::Mutex<Option<SpawnReplyTestHook>>,
}

struct CleanupJob {
    thread_name: &'static str,
    deadline: std::time::Instant,
    operation: CleanupOperation,
}

struct ScheduledCleanupJob {
    id: u64,
    job: CleanupJob,
}

enum CleanupOperation {
    Bounded(Box<dyn FnOnce(CleanupBudget) + Send + 'static>),
    Disposable(Box<dyn FnOnce() + Send + 'static>),
}

/// Mandatory liveness budget supplied by the cleanup scope to cooperative waits.
///
/// A job polls until its own deadline or until the deadline of a [`RemoteCleanup::finish`] that
/// began after the job was queued, whichever comes first. A job queued after that final wait began
/// keeps its own deadline.
#[derive(Clone)]
pub(crate) struct CleanupBudget {
    state: std::sync::Arc<CleanupState>,
    job_id: u64,
    job_deadline: std::time::Instant,
}

impl CleanupBudget {
    #[cfg(test)]
    fn for_job(state: std::sync::Arc<CleanupState>, grace: std::time::Duration) -> Self {
        let job_id = state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .allocate_job_id();
        Self {
            state,
            job_id,
            job_deadline: std::time::Instant::now() + grace,
        }
    }

    fn effective_deadline(&self, workers: &CleanupWorkers) -> std::time::Instant {
        workers
            .finalizations
            .iter()
            .filter(|finalization| self.job_id < finalization.cutoff_job_id)
            .fold(self.job_deadline, |deadline, finalization| {
                std::cmp::min(deadline, finalization.deadline)
            })
    }

    fn wait_for_next_poll(&self) -> bool {
        let workers = self
            .state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = std::time::Instant::now();
        let deadline = self.effective_deadline(&workers);
        if now >= deadline {
            return false;
        }
        let wait = std::cmp::min(CLEANUP_POLL_INTERVAL, deadline.duration_since(now));
        drop(
            self.state
                .changed
                .wait_timeout(workers, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        true
    }
}

/// Single-owner RAII guard for a supervised SSH multiplex master and its private control directory.
///
/// Ownership transfers from directory creation into `rcp-cleanup-supervisor` with the spawn
/// request, back across the `oneshot` reply channel with the spawned child attached, and finally
/// into [`ManagedSshSession`]. If setup is cancelled or fails at any point along that path, `Drop`
/// kills any spawned child and submits ONE bounded [`SshMasterReaper`] so the control directory is
/// removed only after the child has been reaped.
struct SupervisedSshMaster {
    launcher: Option<std::process::Child>,
    control_directory: Option<std::path::PathBuf>,
    state: std::sync::Arc<CleanupState>,
}

impl SupervisedSshMaster {
    fn directory_only(
        control_directory: std::path::PathBuf,
        state: std::sync::Arc<CleanupState>,
    ) -> Self {
        Self {
            launcher: None,
            control_directory: Some(control_directory),
            state,
        }
    }

    fn attach_launcher(&mut self, launcher: std::process::Child) {
        debug_assert!(self.launcher.is_none());
        self.launcher = Some(launcher);
    }

    fn launcher_mut(&mut self) -> &mut std::process::Child {
        self.launcher
            .as_mut()
            .expect("supervised SSH master retains its launcher")
    }

    fn into_managed(
        mut self,
        session: openssh::Session,
        host_key_policy: HostKeyPolicy,
        cleanup: RemoteCleanup,
    ) -> ManagedSshSession {
        let launcher = self
            .launcher
            .take()
            .expect("supervised SSH master takes its launcher once");
        let control_directory = self
            .control_directory
            .take()
            .expect("supervised SSH master takes its control directory once");
        ManagedSshSession::new(
            session,
            launcher,
            control_directory,
            host_key_policy,
            cleanup,
        )
    }
}

impl Drop for SupervisedSshMaster {
    fn drop(&mut self) {
        if let Some(launcher) = self.launcher.as_mut()
            && let Err(error) = launcher.kill()
        {
            tracing::debug!("failed to terminate supervised SSH multiplex master: {error:#}");
        }
        if self.launcher.is_none() && self.control_directory.is_none() {
            return;
        }
        let reaper = SshMasterReaper {
            launcher: self.launcher.take().map(ReapableChild::Std),
            control_directory: self.control_directory.take(),
        };
        let mut workers = self
            .state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        workers.pending = workers
            .pending
            .checked_add(1)
            .expect("cleanup worker count overflow");
        let job_id = workers.allocate_job_id();
        drop(workers);
        let job = ScheduledCleanupJob {
            id: job_id,
            job: CleanupJob {
                thread_name: "rcp-ssh-cleanup",
                deadline: std::time::Instant::now() + REMOTE_CLEANUP_GRACE,
                operation: CleanupOperation::Bounded(Box::new(move |budget| {
                    reaper.reap(&budget);
                })),
            },
        };
        if let Err(error) = self
            .state
            .start_cleanup_job(job, WorkerSpawnFallback::Abandon)
        {
            tracing::error!("failed to start supervised SSH cleanup worker: {error:#}");
        }
    }
}

#[cfg(test)]
impl CleanupState {
    fn run_spawn_reply_test_hook(&self, master: &SupervisedSshMaster) {
        let hook = self
            .spawn_reply_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(hook) = hook
            && let Some(dir) = master.control_directory.as_deref()
        {
            hook(dir);
        }
    }
}

enum SupervisorMessage {
    Cleanup(ScheduledCleanupJob),
    SpawnChild {
        command: Box<std::process::Command>,
        master: SupervisedSshMaster,
        reply: tokio::sync::oneshot::Sender<std::io::Result<SupervisedSshMaster>>,
    },
}

/// Spawn `command` so that, on Linux, the kernel sends the child `SIGTERM` when the thread that
/// spawned it ends (`PR_SET_PDEATHSIG`).
///
/// The signal follows the spawning thread and not the process, which is why the caller is the
/// supervisor thread of the cleanup scope. A child whose parent process was already gone when it
/// asked for the signal exits instead of running the command.
fn spawn_pdeathsig_child(
    command: &mut std::process::Command,
) -> std::io::Result<std::process::Child> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        const ZERO: libc::c_ulong = 0;
        // SAFETY: `getpid` has no preconditions and is always safe to call.
        let parent_pid = unsafe { libc::getpid() };
        let set_pdeathsig = move || {
            // SAFETY: `prctl(PR_SET_PDEATHSIG, SIGTERM, 0, 0, 0)` is async-signal-safe and every
            // variadic argument has the `c_ulong` width expected by Linux `prctl(2)`.
            let rc = unsafe {
                libc::prctl(
                    libc::PR_SET_PDEATHSIG,
                    libc::SIGTERM as libc::c_ulong,
                    ZERO,
                    ZERO,
                    ZERO,
                )
            };
            if rc != 0 {
                return Err(std::io::Error::last_os_error());
            }
            // close the fork-to-prctl race if the parent died before prctl ran
            // SAFETY: `getppid` has no preconditions and is async-signal-safe.
            if unsafe { libc::getppid() } != parent_pid {
                // SAFETY: `_exit` is async-signal-safe and exits the forked child immediately
                // without running parent exit handlers or flushing shared stdio buffers.
                unsafe { libc::_exit(1) };
            }
            Ok(())
        };
        // SAFETY: `set_pdeathsig` calls only async-signal-safe syscalls (`prctl`, `getppid`,
        // `_exit`) and `Error::last_os_error()` (reads `errno` without allocating).
        unsafe {
            command.pre_exec(set_pdeathsig);
        }
    }
    command.spawn()
}

/// Owns all blocking cleanup work started by one rcp invocation.
///
/// Cleaning up a remote resource blocks: ending an SSH connection, for one, means waiting for a
/// process to exit and then removing its control directory. That must not happen where the resource
/// is dropped, which may be an async task, a runtime that is shutting down, or a thread that has to
/// return. The owner therefore signals the process and hands the rest to this scope, which runs it
/// on threads of its own:
///
/// - A supervisor thread, started with the scope, gives each job a worker thread. When no worker can
///   be started, the supervisor runs the job itself, so the job still does not run where the
///   resource was dropped. When the supervisor is gone, the submitter tries to start a worker, and
///   failing that leaks the job: the operating system reclaims what the job owned at process exit.
/// - A job that waits for a process polls within a budget, so a process that never exits cannot keep
///   a thread polling for ever.
/// - Cleanup started from inside a job runs in that job, on its worker and within its budget. Scopes
///   share no workers, so one invocation never waits for the cleanup of another.
/// - [`RemoteCleanup::finish`] gives everything still running one common time limit before the
///   process exits. Work that is still blocked then is abandoned with the process.
///
/// The scope is created before any remote resource is accepted ([`RemoteCleanup::new`]). Each clone
/// is an owner, and [`RemoteCleanup::finish`] waits for the other owners as well.
pub struct RemoteCleanup {
    state: std::sync::Arc<CleanupState>,
    sender: Option<std::sync::mpsc::Sender<SupervisorMessage>>,
}

impl Clone for RemoteCleanup {
    fn clone(&self) -> Self {
        let mut workers = self
            .state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        workers.owners = workers
            .owners
            .checked_add(1)
            .expect("remote cleanup owner count overflow");
        drop(workers);
        Self {
            state: self.state.clone(),
            sender: Some(
                self.sender
                    .as_ref()
                    .expect("a live cleanup owner retains its supervisor sender")
                    .clone(),
            ),
        }
    }
}

impl Drop for RemoteCleanup {
    fn drop(&mut self) {
        let mut workers = self
            .state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        workers.owners = workers
            .owners
            .checked_sub(1)
            .expect("remote cleanup owner drop matches its construction");
        self.state.changed.notify_all();
    }
}

impl std::fmt::Debug for RemoteCleanup {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RemoteCleanup")
            .finish_non_exhaustive()
    }
}

struct CleanupWorkerContext {
    scope_id: usize,
}

impl CleanupWorkerContext {
    fn enter(state: &std::sync::Arc<CleanupState>, budget: CleanupBudget) -> Self {
        let scope_id = std::sync::Arc::as_ptr(state) as usize;
        ACTIVE_REMOTE_CLEANUP_SCOPES.with(|scopes| {
            scopes
                .borrow_mut()
                .push(ActiveCleanupScope { scope_id, budget });
        });
        Self { scope_id }
    }
}

impl Drop for CleanupWorkerContext {
    fn drop(&mut self) {
        ACTIVE_REMOTE_CLEANUP_SCOPES.with(|scopes| {
            let removed = scopes.borrow_mut().pop();
            debug_assert_eq!(removed.map(|scope| scope.scope_id), Some(self.scope_id));
        });
    }
}

struct CleanupWorkerCompletion(std::sync::Arc<CleanupState>);

impl Drop for CleanupWorkerCompletion {
    fn drop(&mut self) {
        let mut workers = self
            .0
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        workers.pending = workers
            .pending
            .checked_sub(1)
            .expect("cleanup worker completion matches a pending worker");
        self.0.changed.notify_all();
    }
}

impl RemoteCleanup {
    /// Create a cleanup scope before any remote-resource ownership is accepted.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if spawning the cleanup supervisor thread fails.
    pub fn new() -> std::io::Result<Self> {
        Self::try_new_with(|operation| {
            std::thread::Builder::new()
                .name("rcp-cleanup-supervisor".to_string())
                .spawn(operation)
        })
    }

    fn try_new_with<F>(start_supervisor: F) -> std::io::Result<Self>
    where
        F: FnOnce(
            Box<dyn FnOnce() + Send + 'static>,
        ) -> std::io::Result<std::thread::JoinHandle<()>>,
    {
        let state = std::sync::Arc::new(CleanupState::default());
        let (sender, receiver) = std::sync::mpsc::channel();
        // retain the scope until every sender is gone so unwinding still drains queued cleanup
        let supervisor_state = state.clone();
        let supervisor = start_supervisor(Box::new(move || {
            while let Ok(message) = receiver.recv() {
                match message {
                    SupervisorMessage::Cleanup(job) => {
                        supervisor_state
                            .start_cleanup_job(job, WorkerSpawnFallback::RunInSupervisor)
                            .expect("the cleanup supervisor owns its worker-spawn fallback");
                    }
                    SupervisorMessage::SpawnChild {
                        mut command,
                        mut master,
                        reply,
                    } => {
                        if reply.is_closed() {
                            // `master` drops here, scheduling directory-only cleanup without spawning
                            continue;
                        }
                        match spawn_pdeathsig_child(&mut command) {
                            Ok(child) => {
                                master.attach_launcher(child);
                                #[cfg(test)]
                                master.state.run_spawn_reply_test_hook(&master);
                                // if the caller abandoned `reply_rx` before or after `reply.send`,
                                // `SupervisedSshMaster::drop` kills/reaps the child before removing
                                // `control_directory` in a single reaper
                                let _ = reply.send(Ok(master));
                            }
                            Err(error) => {
                                // `master` drops here, scheduling directory-only cleanup
                                let _ = reply.send(Err(error));
                            }
                        }
                    }
                }
            }
        }))?;
        *state
            .supervisor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(supervisor);
        Ok(Self {
            state,
            sender: Some(sender),
        })
    }

    fn scope_id(&self) -> usize {
        std::sync::Arc::as_ptr(&self.state) as usize
    }

    fn current_budget(&self) -> Option<CleanupBudget> {
        let scope_id = self.scope_id();
        ACTIVE_REMOTE_CLEANUP_SCOPES.with(|scopes| {
            scopes
                .borrow()
                .iter()
                .rev()
                .find(|scope| scope.scope_id == scope_id)
                .map(|scope| scope.budget.clone())
        })
    }

    fn submit(&self, job: CleanupJob) -> std::io::Result<()> {
        let mut workers = self
            .state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        workers.pending = workers
            .pending
            .checked_add(1)
            .expect("cleanup worker count overflow");
        let job_id = workers.allocate_job_id();
        drop(workers);
        let job = ScheduledCleanupJob { id: job_id, job };
        match self
            .sender
            .as_ref()
            .expect("a live cleanup owner retains its supervisor sender")
            .send(SupervisorMessage::Cleanup(job))
        {
            Ok(()) => Ok(()),
            Err(error) => {
                let SupervisorMessage::Cleanup(job) = error.0 else {
                    unreachable!("submitted message was Cleanup");
                };
                tracing::error!(
                    "remote cleanup supervisor stopped unexpectedly; starting an isolated fallback worker"
                );
                self.state
                    .start_cleanup_job(job, WorkerSpawnFallback::Abandon)
            }
        }
    }

    /// Put a freshly created control directory under a guard before its master is spawned: a setup
    /// that fails from here on still removes the directory.
    fn supervise_control_directory(
        &self,
        control_directory: std::path::PathBuf,
    ) -> SupervisedSshMaster {
        SupervisedSshMaster::directory_only(control_directory, self.state.clone())
    }

    #[cfg(test)]
    fn set_spawn_reply_hook(&self, hook: SpawnReplyTestHook) {
        *self
            .state
            .spawn_reply_hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(hook);
    }

    /// Spawn a long-lived child on the dedicated `rcp-cleanup-supervisor` OS thread so Linux
    /// `PR_SET_PDEATHSIG(SIGTERM)` is bound to a thread that stays alive for the entire lifetime
    /// of every `RemoteCleanup` owner and fires immediately if this process dies abruptly
    /// ([`spawn_pdeathsig_child`]).
    async fn spawn_supervised_ssh_master(
        &self,
        command: std::process::Command,
        master: SupervisedSshMaster,
    ) -> std::io::Result<SupervisedSshMaster> {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        self.sender
            .as_ref()
            .expect("a live cleanup owner retains its supervisor sender")
            .send(SupervisorMessage::SpawnChild {
                command: Box::new(command),
                master,
                reply: reply_tx,
            })
            // `mpsc::SendError` carries only the unsent message; drop it so `master` cleans up
            .map_err(|_send_err| {
                std::io::Error::other("remote cleanup supervisor stopped before spawning child")
            })?;
        // oneshot `RecvError` carries no payload beyond the dropped supervisor sender
        reply_rx.await.map_err(|_closed| {
            std::io::Error::other("remote cleanup supervisor dropped spawn reply channel")
        })?
    }

    fn submit_disposable<F>(&self, thread_name: &'static str, operation: F) -> std::io::Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        self.submit(CleanupJob {
            thread_name,
            deadline: std::time::Instant::now() + REMOTE_CLEANUP_GRACE,
            operation: CleanupOperation::Disposable(Box::new(operation)),
        })
    }

    fn submit_bounded<F>(&self, thread_name: &'static str, operation: F) -> std::io::Result<()>
    where
        F: FnOnce(CleanupBudget) + Send + 'static,
    {
        self.submit(CleanupJob {
            thread_name,
            deadline: std::time::Instant::now() + REMOTE_CLEANUP_GRACE,
            operation: CleanupOperation::Bounded(Box::new(operation)),
        })
    }

    /// Drop `value`, whose drop may block, on a cleanup worker. Inside a job of this scope the value
    /// is dropped at once, as in [`Self::defer_bounded`].
    fn defer_drop<T>(&self, value: T, thread_name: &'static str)
    where
        T: Send + 'static,
    {
        if self.current_budget().is_some() {
            drop(value);
            return;
        }
        if let Err(error) = self.submit_disposable(thread_name, move || drop(value)) {
            tracing::error!("failed to start deferred cleanup worker: {error:#}");
        }
    }

    /// Run `operation` with a budget on a cleanup worker, without blocking the caller.
    ///
    /// Called from a job of this same scope, it runs at once on that job's worker and within that
    /// job's budget: nested cleanup stays in its parent. A job of another scope does not count, so
    /// scopes never run each other's work.
    fn defer_bounded<F>(&self, thread_name: &'static str, operation: F)
    where
        F: FnOnce(CleanupBudget) + Send + 'static,
    {
        if let Some(budget) = self.current_budget() {
            operation(budget);
            return;
        }
        if let Err(error) = self.submit_bounded(thread_name, operation) {
            tracing::error!("failed to start bounded cleanup worker: {error:#}");
        }
    }

    /// Wait for this invocation's remaining owners and cleanup jobs under one shared time budget.
    pub fn finish(self) {
        let _supervisor_joined = self.finish_with_grace(REMOTE_CLEANUP_GRACE);
    }

    fn finish_with_grace(mut self, grace: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + grace;
        let state = self.state.clone();
        let mut workers = state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cutoff_job_id = workers.next_job_id;
        workers.finalizations.push(CleanupFinalization {
            cutoff_job_id,
            deadline,
        });
        state.changed.notify_all();
        drop(workers);
        // this owner cannot submit more work. Closing its sender before waiting lets an otherwise
        // idle supervisor retire concurrently with workers instead of starting after grace expires.
        drop(self.sender.take());
        let mut workers = state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while workers.owners > 1
            || workers.pending > 0
            || workers.threads.iter().any(|worker| !worker.is_finished())
            || state
                .supervisor
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
                .is_some_and(|supervisor| !supervisor.is_finished())
        {
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            // pending completion is signaled just before the OS marks its JoinHandle finished.
            // poll that final transition under the same deadline rather than performing an
            // unbounded join or detaching an almost-finished worker.
            let wait = std::cmp::min(
                CLEANUP_POLL_INTERVAL,
                deadline.saturating_duration_since(now),
            );
            let (next, _) = state
                .changed
                .wait_timeout(workers, wait)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            workers = next;
        }
        let remaining_owners = workers.owners.saturating_sub(1);
        let pending = workers.pending;
        let mut completed = Vec::new();
        let mut still_running = Vec::new();
        for worker in std::mem::take(&mut workers.threads) {
            if worker.is_finished() {
                completed.push(worker);
            } else {
                still_running.push(worker);
            }
        }
        let unfinished_workers = still_running.len();
        workers.threads = still_running;
        drop(workers);
        for worker in completed {
            if let Err(error) = worker.join() {
                tracing::debug!("deferred remote cleanup worker panicked: {error:?}");
            }
        }
        if pending > 0 || unfinished_workers > 0 {
            tracing::debug!(
                "{pending} deferred remote cleanup job(s) and {unfinished_workers} worker thread(s) did not finish within {}; abandoning them at process exit",
                humantime::format_duration(grace)
            );
        }
        if remaining_owners > 0 {
            tracing::debug!(
                "{remaining_owners} remote cleanup owner(s) remained live after {}; abandoning their cleanup at process exit",
                humantime::format_duration(grace)
            );
        }
        let supervisor = state
            .supervisor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        match supervisor {
            Some(supervisor) if supervisor.is_finished() => {
                if let Err(error) = supervisor.join() {
                    tracing::debug!("remote cleanup supervisor panicked: {error:?}");
                }
                true
            }
            Some(_) => {
                tracing::debug!(
                    "remote cleanup supervisor did not finish within its shared cleanup grace"
                );
                false
            }
            None => true,
        }
    }
}

/// What becomes of a cleanup job when no worker thread can be started for it.
#[derive(Clone, Copy)]
enum WorkerSpawnFallback {
    /// The supervisor, which asked for the worker, runs the job on its own thread.
    RunInSupervisor,
    /// The job is leaked, and the operating system reclaims what it owned at process exit. For a
    /// job that must not run on the thread that submits it.
    Abandon,
}

impl CleanupState {
    fn start_cleanup_job(
        self: &std::sync::Arc<Self>,
        job: ScheduledCleanupJob,
        fallback: WorkerSpawnFallback,
    ) -> std::io::Result<()> {
        let thread_name = job.job.thread_name;
        // retain the job until the OS confirms worker creation. The start gate lets the handle enter
        // shared state before the worker can finish, without holding that mutex across thread spawn.
        let job = std::sync::Arc::new(std::sync::Mutex::new(Some(job)));
        let worker_job = job.clone();
        let state = self.clone();
        let (start_tx, start_rx) = std::sync::mpsc::channel();
        match std::thread::Builder::new()
            .name(thread_name.to_string())
            .spawn(move || {
                if start_rx.recv().is_err() {
                    return;
                }
                let job = worker_job
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some(job) = job {
                    state.run_cleanup_job(job);
                }
            }) {
            Ok(worker) => {
                self.workers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .threads
                    .push(worker);
                if start_tx.send(()).is_err() {
                    let job = job
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take()
                        .expect("a failed worker start signal retains its job");
                    return self.handle_worker_start_failure(
                        job,
                        fallback,
                        std::io::Error::other("cleanup worker exited before its start signal"),
                    );
                }
                Ok(())
            }
            Err(error) => {
                let job = job
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                    .expect("a failed cleanup worker start retains its job");
                self.handle_worker_start_failure(job, fallback, error)
            }
        }
    }

    fn handle_worker_start_failure(
        self: &std::sync::Arc<Self>,
        job: ScheduledCleanupJob,
        fallback: WorkerSpawnFallback,
        error: std::io::Error,
    ) -> std::io::Result<()> {
        match fallback {
            WorkerSpawnFallback::RunInSupervisor => {
                tracing::error!(
                    "failed to start deferred cleanup worker; running cleanup in its supervisor: {error:#}"
                );
                self.run_cleanup_job(job);
                Ok(())
            }
            WorkerSpawnFallback::Abandon => {
                tracing::error!(
                    "failed to start an isolated fallback cleanup worker; leaking the cleanup job for process-exit reclamation: {error:#}"
                );
                std::mem::forget(job);
                let mut workers = self
                    .workers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                workers.pending = workers
                    .pending
                    .checked_sub(1)
                    .expect("abandoned cleanup matches a pending job");
                self.changed.notify_all();
                Err(error)
            }
        }
    }

    fn run_cleanup_job(self: &std::sync::Arc<Self>, scheduled: ScheduledCleanupJob) {
        let _completion = CleanupWorkerCompletion(self.clone());
        let budget = CleanupBudget {
            state: self.clone(),
            job_id: scheduled.id,
            job_deadline: scheduled.job.deadline,
        };
        let _context = CleanupWorkerContext::enter(self, budget.clone());
        let operation = move || match scheduled.job.operation {
            CleanupOperation::Bounded(operation) => operation(budget),
            CleanupOperation::Disposable(operation) => operation(),
        };
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation)).is_err() {
            tracing::debug!("deferred remote cleanup job panicked");
        }
    }
}

/// Owns a Tokio task and aborts it if its supervising future is cancelled.
pub struct AbortOnDropTask<T>(tokio::task::JoinHandle<T>);

impl<T> std::fmt::Debug for AbortOnDropTask<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortOnDropTask")
            .field("id", &self.0.id())
            .field("is_finished", &self.0.is_finished())
            .finish()
    }
}

impl<T> AbortOnDropTask<T> {
    /// Retain a task under cancellation-safe ownership.
    #[must_use]
    pub fn new(task: tokio::task::JoinHandle<T>) -> Self {
        Self(task)
    }

    /// Await and consume the retained task.
    ///
    /// # Errors
    ///
    /// Returns a [`tokio::task::JoinError`] if the underlying task panicked or was cancelled.
    pub async fn join(mut self) -> Result<T, tokio::task::JoinError> {
        (&mut self.0).await
    }

    async fn wait(&mut self) -> Result<T, tokio::task::JoinError> {
        (&mut self.0).await
    }

    fn abort(&self) {
        self.0.abort();
    }

    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Drop for AbortOnDropTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Default)]
pub(crate) struct CapturedOutput {
    pub(crate) bytes: Vec<u8>,
    pub(crate) truncated: bool,
    pub(crate) read_error: Option<std::io::Error>,
}

impl CapturedOutput {
    pub(crate) fn rendered(&self) -> String {
        let body = String::from_utf8_lossy(&self.bytes);
        let truncation = self.truncated.then(|| {
            format!(
                "[output truncated to the last {} bytes]\n",
                self.bytes.len()
            )
        });
        let read_error = self
            .read_error
            .as_ref()
            .map(|error| format!("\n[output read failed: {error:#}]"));
        format!(
            "{}{}{}",
            truncation.as_deref().unwrap_or_default(),
            body,
            read_error.as_deref().unwrap_or_default()
        )
    }
}

fn retain_bounded_tail(output: &mut Vec<u8>, input: &[u8], limit: usize) -> bool {
    if input.is_empty() {
        return false;
    }
    if limit == 0 {
        return true;
    }
    if input.len() >= limit {
        let truncated = !output.is_empty() || input.len() > limit;
        output.clear();
        output.extend_from_slice(&input[input.len() - limit..]);
        return truncated;
    }
    let overflow = output
        .len()
        .saturating_add(input.len())
        .saturating_sub(limit);
    if overflow > 0 {
        output.drain(..overflow);
    }
    output.extend_from_slice(input);
    overflow > 0
}

async fn drain_bounded_output_forwarding<R, F>(
    mut reader: R,
    limit: usize,
    mut forward: F,
) -> CapturedOutput
where
    R: tokio::io::AsyncRead + Unpin,
    F: FnMut(&[u8]),
{
    use tokio::io::AsyncReadExt;

    let mut output = CapturedOutput::default();
    // heap-allocate the read buffer so concurrent stdout/stderr drains don't bloat async state machines
    let mut chunk = vec![0_u8; 8192];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(bytes_read) => {
                forward(&chunk[..bytes_read]);
                output.truncated |=
                    retain_bounded_tail(&mut output.bytes, &chunk[..bytes_read], limit);
            }
            Err(error) => {
                output.read_error = Some(error);
                break;
            }
        }
    }
    output
}

pub(crate) async fn drain_bounded_output<R>(reader: R, limit: usize) -> CapturedOutput
where
    R: tokio::io::AsyncRead + Unpin,
{
    drain_bounded_output_forwarding(reader, limit, |_| {}).await
}

struct Utf8ChunkForwarder<F> {
    pending: Vec<u8>,
    forward: F,
}

impl<F> Utf8ChunkForwarder<F>
where
    F: FnMut(&str),
{
    fn new(forward: F) -> Self {
        Self {
            pending: Vec::new(),
            forward,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.pending.extend_from_slice(chunk);
        let complete = complete_utf8_prefix_len(&self.pending);
        if complete == 0 {
            return;
        }
        let incomplete = self.pending.split_off(complete);
        let output = String::from_utf8_lossy(&self.pending);
        (self.forward)(&output);
        self.pending = incomplete;
    }

    fn finish(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let output = String::from_utf8_lossy(&self.pending);
        (self.forward)(&output);
        self.pending.clear();
    }
}

fn complete_utf8_prefix_len(bytes: &[u8]) -> usize {
    let mut consumed = 0;
    while consumed < bytes.len() {
        match std::str::from_utf8(&bytes[consumed..]) {
            Ok(_) => return bytes.len(),
            Err(error) => {
                consumed += error.valid_up_to();
                let Some(invalid) = error.error_len() else {
                    return consumed;
                };
                consumed += invalid;
            }
        }
    }
    bytes.len()
}

async fn drain_rcpd_output<R>(reader: R, host: String, stream: &'static str) -> CapturedOutput
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut forwarder = Utf8ChunkForwarder::new(move |output: &str| {
        let output = output.trim_end_matches(['\r', '\n']);
        if !output.is_empty() {
            tracing::debug!(host, stream, output, "rcpd output");
        }
    });
    let captured = drain_bounded_output_forwarding(reader, DIAGNOSTIC_CAPTURE_LIMIT, |chunk| {
        forwarder.push(chunk);
    })
    .await;
    forwarder.finish();
    captured
}

/// Prefix for an intentional daemon refusal in place of a readiness record.
pub const RCPD_STARTUP_ERROR_PREFIX: &str = "RCP_ERROR ";

#[derive(Debug)]
struct PeerPreparationCancelled;

impl std::fmt::Display for PeerPreparationCancelled {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("rcpd preparation cancelled because peer preparation failed")
    }
}

impl std::error::Error for PeerPreparationCancelled {}

/// Cancellation and owned-work completion policy for one endpoint preparation.
#[derive(Clone)]
pub(crate) struct PreparationContext {
    cancellation: tokio_util::sync::CancellationToken,
    cleanup: RemoteCleanup,
    control_directory_exclusions: std::sync::Arc<[std::path::PathBuf]>,
}

enum ReapableChild {
    Std(std::process::Child),
    Tokio(tokio::process::Child),
}

impl ReapableChild {
    fn try_wait_exited(&mut self) -> std::io::Result<bool> {
        match self {
            Self::Std(child) => child.try_wait().map(|status| status.is_some()),
            Self::Tokio(child) => child.try_wait().map(|status| status.is_some()),
        }
    }
}

struct SshMasterReaper {
    launcher: Option<ReapableChild>,
    control_directory: Option<std::path::PathBuf>,
}

pub(crate) fn poll_process_exit_until_deadline(
    budget: &CleanupBudget,
    mut try_wait: impl FnMut() -> std::io::Result<bool>,
) -> std::io::Result<bool> {
    loop {
        if try_wait()? {
            return Ok(true);
        }
        if !budget.wait_for_next_poll() {
            return Ok(false);
        }
    }
}

fn reap_process_and_control_directory(
    budget: &CleanupBudget,
    control_directory: Option<&std::path::Path>,
    try_wait: impl FnMut() -> std::io::Result<bool>,
) {
    let master_exited = match poll_process_exit_until_deadline(budget, try_wait) {
        Ok(exited) => exited,
        Err(error) => {
            tracing::debug!("failed to reap SSH multiplex master: {error:#}");
            false
        }
    };
    if !master_exited {
        tracing::debug!(
            "SSH multiplex master did not exit within its cleanup budget; preserving its control directory"
        );
    }
    if master_exited
        && let Some(control_directory) = control_directory
        && let Err(error) = std::fs::remove_dir_all(control_directory)
    {
        tracing::debug!(
            "failed to remove SSH control directory {}: {error:#}",
            control_directory.display()
        );
    }
}

impl SshMasterReaper {
    fn reap(mut self, budget: &CleanupBudget) {
        if let Some(launcher) = self.launcher.as_mut() {
            reap_process_and_control_directory(budget, self.control_directory.as_deref(), || {
                launcher.try_wait_exited()
            });
        } else {
            reap_process_and_control_directory(budget, self.control_directory.as_deref(), || {
                Ok(true)
            });
        }
    }
}

/// Owned child process whose `Drop` terminates and deterministically reaps the child through
/// [`RemoteCleanup`] if it was not already reaped by [`Self::wait`].
pub(crate) struct ManagedChildProcess {
    child: Option<tokio::process::Child>,
    cleanup: RemoteCleanup,
}

impl ManagedChildProcess {
    pub(crate) fn new(child: tokio::process::Child, cleanup: RemoteCleanup) -> Self {
        Self {
            child: Some(child),
            cleanup,
        }
    }

    pub(crate) fn child_mut(&mut self) -> &mut tokio::process::Child {
        self.child
            .as_mut()
            .expect("managed child process remains owned before wait completes")
    }

    pub(crate) fn id(&self) -> Option<u32> {
        self.child.as_ref().and_then(tokio::process::Child::id)
    }

    pub(crate) async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = self.child_mut().wait().await?;
        // child is now reaped; disarm Drop so teardown does not schedule a redundant reaper
        self.child = None;
        Ok(status)
    }
}

impl Drop for ManagedChildProcess {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        if let Err(error) = child.start_kill() {
            tracing::debug!("failed to terminate managed SSH child process: {error:#}");
        }
        let reaper = SshMasterReaper {
            launcher: Some(ReapableChild::Tokio(child)),
            control_directory: None,
        };
        self.cleanup
            .defer_bounded("rcp-ssh-child-cleanup", move |budget| reaper.reap(&budget));
    }
}

struct ManagedSshSessionInner {
    session: Option<openssh::Session>,
    launcher: Option<std::process::Child>,
    control_directory: Option<std::path::PathBuf>,
    host_key_policy: HostKeyPolicy,
    next_exec_log_id: std::sync::atomic::AtomicU64,
    primary_forwards: ssh_tunnel::PrimaryForwardLock,
    cleanup: RemoteCleanup,
}

impl Drop for ManagedSshSessionInner {
    fn drop(&mut self) {
        // release the resumed native-mux handle without asking it to shut down the externally owned
        // master. Signal that retained process before returning from Drop, then move reaping and
        // directory removal to an executor that remains available after Tokio shutdown.
        let _detached_paths = self.session.take().map(openssh::Session::detach);
        if let Some(launcher) = self.launcher.as_mut()
            && let Err(error) = launcher.kill()
        {
            tracing::debug!("failed to terminate SSH multiplex master: {error:#}");
        }
        let reaper = SshMasterReaper {
            launcher: self.launcher.take().map(ReapableChild::Std),
            control_directory: self.control_directory.take(),
        };
        self.cleanup
            .defer_bounded("rcp-ssh-cleanup", move |budget| reaper.reap(&budget));
    }
}

/// An SSH connection: a retained OpenSSH multiplex master, `ssh -M -N`, and its private control
/// directory.
///
/// The master runs in the foreground as a child of this process for as long as the connection is
/// used, and each remote command opens a channel through its control socket. Its owners, in order:
///
/// 1. The supervisor thread of the cleanup scope starts it
///    ([`RemoteCleanup::spawn_supervised_ssh_master`]), so that on Linux the kernel signals it when
///    this process dies, however it dies. [`ssh_master_args`] has its options, and
///    [`ssh_control_directory`] says where its socket may be placed.
/// 2. Until the control socket appears, a [`SupervisedSshMaster`] guard owns the process and the
///    directory. A setup that is cancelled or runs out of time drops the guard.
/// 3. The guard then becomes this type, which every user of the connection clones.
///
/// Whichever owner is dropped last signals the master before it returns and hands the waiting to
/// [`RemoteCleanup`], so that drop neither blocks nor depends on Tokio still running. The control
/// directory is removed only once the master has exited: a master that has not exited within its
/// [`CleanupBudget`] keeps its directory, because removing it would take the socket from under a
/// process that may still be alive.
#[derive(Clone)]
pub(crate) struct ManagedSshSession(std::sync::Arc<ManagedSshSessionInner>);

impl std::fmt::Debug for ManagedSshSession {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManagedSshSession")
            .finish_non_exhaustive()
    }
}

impl ManagedSshSession {
    fn new(
        session: openssh::Session,
        launcher: std::process::Child,
        control_directory: std::path::PathBuf,
        host_key_policy: HostKeyPolicy,
        cleanup: RemoteCleanup,
    ) -> Self {
        Self(std::sync::Arc::new(ManagedSshSessionInner {
            session: Some(session),
            launcher: Some(launcher),
            control_directory: Some(control_directory),
            host_key_policy,
            next_exec_log_id: std::sync::atomic::AtomicU64::new(0),
            primary_forwards: std::sync::Arc::default(),
            cleanup,
        }))
    }

    pub(crate) fn cleanup(&self) -> RemoteCleanup {
        self.0.cleanup.clone()
    }

    pub(crate) fn host_key_policy(&self) -> HostKeyPolicy {
        self.0.host_key_policy
    }

    pub(crate) fn control_path(&self) -> std::path::PathBuf {
        self.0
            .control_directory
            .as_ref()
            .expect("managed SSH control directory is present before final drop")
            .join("master")
    }

    #[cfg(test)]
    pub(crate) fn launcher_pid(&self) -> Option<u32> {
        self.0.launcher.as_ref().map(std::process::Child::id)
    }

    /// Path of a fresh `ssh -E` log for one command run through this connection. It lies in the
    /// control directory and is removed with it.
    fn alloc_exec_log_path(&self) -> std::path::PathBuf {
        let id = self
            .0
            .next_exec_log_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.0
            .control_directory
            .as_ref()
            .expect("managed SSH control directory is present before final drop")
            .join(format!("exec-{id}.log"))
    }
}

impl std::ops::Deref for ManagedSshSession {
    type Target = openssh::Session;

    fn deref(&self) -> &Self::Target {
        self.0
            .session
            .as_ref()
            .expect("managed SSH session is present before final drop")
    }
}

pub(crate) trait SshSessionOwner:
    Clone + std::ops::Deref<Target = openssh::Session> + Send + Sync + 'static
{
}

impl<T> SshSessionOwner for T where
    T: Clone + std::ops::Deref<Target = openssh::Session> + Send + Sync + 'static
{
}

impl PreparationContext {
    fn new(cancellation: tokio_util::sync::CancellationToken, cleanup: RemoteCleanup) -> Self {
        Self {
            cancellation,
            cleanup,
            control_directory_exclusions: Vec::new().into(),
        }
    }

    pub(crate) fn uncancelled(cleanup: RemoteCleanup) -> Self {
        Self::new(tokio_util::sync::CancellationToken::new(), cleanup)
    }

    pub(crate) fn with_control_directory_exclusions(
        mut self,
        exclusions: std::sync::Arc<[std::path::PathBuf]>,
    ) -> Self {
        self.control_directory_exclusions = exclusions;
        self
    }

    fn cancellation_error() -> anyhow::Error {
        anyhow::Error::new(PeerPreparationCancelled)
    }

    fn ensure_active(&self) -> anyhow::Result<()> {
        if self.cancellation.is_cancelled() {
            return Err(Self::cancellation_error());
        }
        Ok(())
    }

    fn record_owned_completion<T>(
        cleanup: &RemoteCleanup,
        result: Result<anyhow::Result<T>, tokio::task::JoinError>,
        operation: &str,
        timing: &str,
    ) where
        T: Send + 'static,
    {
        match result {
            Ok(Ok(value)) => {
                tracing::debug!("{operation} completed {timing}");
                cleanup.defer_drop(value, "rcp-owned-result-dispose");
            }
            Ok(Err(error)) => {
                tracing::debug!("{operation} failed {timing}: {error:#}");
            }
            Err(error) => {
                tracing::debug!("{operation} owner task failed {timing}: {error:#}");
            }
        }
    }

    async fn finish_or_abort_owned_during_grace<T>(
        &self,
        mut task: AbortOnDropTask<anyhow::Result<T>>,
        grace: std::time::Duration,
        operation: &'static str,
    ) where
        T: Send + 'static,
    {
        match tokio::time::timeout(grace, task.wait()).await {
            Ok(result) => {
                Self::record_owned_completion(
                    &self.cleanup,
                    result,
                    operation,
                    "during cancellation grace",
                );
            }
            Err(_) => {
                self.abort_owned(task, operation, "cancellation grace");
            }
        }
    }

    /// Await cancellation-safe work that owns no process or session after its future is dropped.
    pub(crate) async fn run<T>(
        &self,
        operation: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => Err(Self::cancellation_error()),
            result = operation => result,
        }
    }

    /// Await a transaction with no wall-clock deadline, closing its local owner after cancellation.
    pub(crate) async fn run_cancellation_owned_transaction<T>(
        &self,
        task: tokio::task::JoinHandle<anyhow::Result<T>>,
        grace: std::time::Duration,
        operation: &'static str,
    ) -> anyhow::Result<T>
    where
        T: Send + 'static,
    {
        let mut task = AbortOnDropTask::new(task);
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => {
                self.finish_or_abort_owned_during_grace(task, grace, operation).await;
                Err(Self::cancellation_error())
            }
            result = task.wait() => result
                .with_context(|| format!("{operation} owner task failed"))?,
        }
    }

    fn abort_owned<T>(
        &self,
        task: AbortOnDropTask<anyhow::Result<T>>,
        operation: &str,
        reason: &str,
    ) where
        T: Send + 'static,
    {
        task.abort();
        let cleanup = self.cleanup.clone();
        let result_cleanup = cleanup.clone();
        let operation = operation.to_string();
        let reason = reason.to_string();
        let completion_timing = format!("as {reason} arrived");
        cleanup.defer_bounded("rcp-owned-task-reap", move |budget| {
            while !task.is_finished() {
                if !budget.wait_for_next_poll() {
                    tracing::debug!(
                        "{operation} owner task did not finish after {reason} within its cleanup budget"
                    );
                    return;
                }
            }
            let result = futures::executor::block_on(task.join());
            Self::record_owned_completion(
                &result_cleanup,
                result,
                &operation,
                &completion_timing,
            );
        });
    }

    async fn run_abortable_with_deadline<T>(
        &self,
        task: tokio::task::JoinHandle<anyhow::Result<T>>,
        operation: &str,
        deadline: BootstrapDeadline,
    ) -> anyhow::Result<T>
    where
        T: Send + 'static,
    {
        let mut task = AbortOnDropTask::new(task);
        tokio::select! {
            biased;
            () = self.cancellation.cancelled() => {
                self.abort_owned(task, operation, "peer cancellation");
                Err(Self::cancellation_error())
            }
            result = deadline.wait(operation, task.wait()) => {
                match result {
                    Ok(result) => result
                        .with_context(|| format!("{operation} owner task failed"))?,
                    Err(error) => {
                        self.abort_owned(task, operation, "its bootstrap deadline");
                        Err(error)
                    }
                }
            }
        }
    }

    /// Run a remote command in an owned task so cancellation cannot orphan its local SSH child.
    fn remote_output_task<S: SshSessionOwner>(
        mut command: openssh::OwningCommand<S>,
        operation: String,
    ) -> tokio::task::JoinHandle<anyhow::Result<std::process::Output>> {
        tokio::spawn(async move {
            command
                .stdin(openssh::Stdio::null())
                .stdout(openssh::Stdio::piped())
                .stderr(openssh::Stdio::piped());
            let mut child = command
                .spawn()
                .await
                .with_context(|| format!("{operation} failed to start"))?;
            let stdout = child
                .stdout()
                .take()
                .with_context(|| format!("{operation} stdout was not piped"))?;
            let stderr = child
                .stderr()
                .take()
                .with_context(|| format!("{operation} stderr was not piped"))?;
            let (status, stdout, stderr) = tokio::join!(
                child.wait(),
                drain_bounded_output(stdout, DIAGNOSTIC_CAPTURE_LIMIT),
                drain_bounded_output(stderr, DIAGNOSTIC_CAPTURE_LIMIT),
            );
            let status = status.with_context(|| format!("{operation} failed to wait"))?;
            let stdout = finish_remote_output_capture(&operation, "stdout", stdout, true)?;
            let stderr = finish_remote_output_capture(&operation, "stderr", stderr, false)?;
            Ok(std::process::Output {
                status,
                stdout,
                stderr,
            })
        })
    }

    /// Run a remote probe with its required hard deadline.
    ///
    /// On deadline the local SSH channel is explicitly aborted. The remote command may outlive
    /// that channel, which is why this is reserved for probes whose hard deadline is itself part
    /// of the protocol contract, never for staging ownership.
    async fn remote_output<S: SshSessionOwner>(
        &self,
        command: openssh::OwningCommand<S>,
        operation: &str,
        deadline: BootstrapDeadline,
    ) -> anyhow::Result<std::process::Output> {
        self.run_abortable_with_deadline(
            Self::remote_output_task(command, operation.to_string()),
            operation,
            deadline,
        )
        .await
    }
}

pub(crate) fn finish_remote_output_capture(
    operation: &str,
    stream: &str,
    mut output: CapturedOutput,
    reject_truncation: bool,
) -> anyhow::Result<Vec<u8>> {
    if let Some(error) = output.read_error.take() {
        return Err(error).with_context(|| format!("failed to read {operation} {stream}"));
    }
    if output.truncated && reject_truncation {
        anyhow::bail!(
            "{operation} {stream} exceeded the {DIAGNOSTIC_CAPTURE_LIMIT}-byte capture limit"
        );
    }
    if output.truncated {
        Ok(output.rendered().into_bytes())
    } else {
        Ok(output.bytes)
    }
}

/// How long one stage of preparing an endpoint may take.
///
/// The remote commands of the bootstrap (the `HOME` lookup, executable checks, `PATH` discovery,
/// version probes) and the stages of a deployment each wait under one of these, so that a hanging
/// SSH channel ends its own stage instead of blocking what would be tried next. The limit is per
/// stage: it does not bound how long a binary takes to transmit.
#[derive(Clone, Copy)]
pub(crate) struct BootstrapDeadline(std::time::Duration);

impl BootstrapDeadline {
    pub(crate) const fn new(duration: std::time::Duration) -> Self {
        Self(duration)
    }

    fn at_least(self, minimum: std::time::Duration) -> Self {
        Self(std::cmp::max(self.0, minimum))
    }

    async fn run<T>(
        self,
        operation: &str,
        future: impl std::future::Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        self.wait(operation, future).await?
    }

    async fn wait<T>(
        self,
        operation: &str,
        future: impl std::future::Future<Output = T>,
    ) -> anyhow::Result<T> {
        tokio::time::timeout(self.0, future).await.with_context(|| {
            format!(
                "{operation} timed out after {}",
                humantime::format_duration(self.0)
            )
        })
    }
}

mod bandwidth;
mod deploy;
pub mod port_ranges;
pub mod protocol;
mod socket_buffers;
use socket_buffers::{ReceiveBufferRequest, SendBufferRequest};
pub mod ssh_tunnel;
pub mod stdio;
pub mod streams;
pub mod tls;
pub mod tracelog;
pub mod transport;
pub mod version;

pub use bandwidth::BandwidthLimit;

/// Network profile for TCP configuration tuning
///
/// Profiles provide pre-configured settings optimized for different network environments.
/// The Datacenter profile is optimized for high-bandwidth, low-latency datacenter networks,
/// while the Internet profile uses more conservative settings suitable for internet connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum NetworkProfile {
    /// Optimized for datacenter networks: <1ms RTT, 25-100 Gbps
    /// Uses aggressive buffer sizes
    #[default]
    Datacenter,
    /// Conservative settings for internet connections
    /// Uses standard buffer sizes
    Internet,
}

impl std::fmt::Display for NetworkProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Datacenter => write!(f, "datacenter"),
            Self::Internet => write!(f, "internet"),
        }
    }
}

impl std::str::FromStr for NetworkProfile {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "datacenter" => Ok(Self::Datacenter),
            "internet" => Ok(Self::Internet),
            _ => Err(format!(
                "invalid network profile '{s}', expected 'datacenter' or 'internet'"
            )),
        }
    }
}

impl NetworkProfile {
    /// Returns the TCP socket buffer size this profile wants on data connections: 16 MiB for
    /// datacenter and 2 MiB for internet.
    ///
    /// This is the one size a profile selects. Each end of a data connection asks its kernel for
    /// it only where that yields more than the kernel's own sizing would (see
    /// [`connect_tcp_data`] and [`accept_tcp_data`]). It is also the default for the remote copy
    /// buffer ([`TcpConfig::effective_buffer_size`]) and for how much of that buffer each side
    /// keeps per data connection between files
    /// ([`TcpConfig::effective_buffer_retention_limit`]); those do not follow what the socket ends
    /// up with.
    #[must_use]
    pub fn socket_buffer_size(&self) -> usize {
        match self {
            Self::Datacenter => 16 * 1024 * 1024,
            Self::Internet => 2 * 1024 * 1024,
        }
    }
}

/// Configuration for TCP connections
///
/// Used to configure TCP listeners and clients for file transfers.
#[derive(Debug, Clone)]
pub struct TcpConfig {
    /// Port ranges to use for TCP connections (e.g., "8000-8999,9000-9999")
    pub port_ranges: Option<String>,
    /// Connection timeout for remote operations (seconds)
    pub conn_timeout_sec: u64,
    /// Network profile for tuning (default: Datacenter)
    pub network_profile: NetworkProfile,
    /// Maximum transfer buffer and file I/O request size; defaults to the profile's socket buffer
    /// size.
    pub buffer_size: Option<usize>,
    /// Maximum transfer buffer each side keeps per data connection between files; defaults to the
    /// smaller of the copy buffer and the profile's socket buffer size. Zero disables retention
    /// without changing I/O chunk sizes.
    pub buffer_retention_limit: Option<usize>,
    /// Liveness budget for every rcp TCP connection (seconds), 0 disables it.
    /// See [`ConnectionKind`].
    pub keepalive_sec: u64,
    /// Optional aggregate source-to-destination data-stream throughput cap in bytes per second.
    /// Applied only to pooled data connections on the source daemon; control streams remain
    /// unthrottled.
    pub bandwidth_limit: Option<std::num::NonZeroU64>,
}

/// Default ceiling for concurrent remote data connections.
pub const DEFAULT_MAX_CONNECTIONS: usize = 100;

/// Default multiplier for pending writes (4× `max_connections`).
pub const DEFAULT_PENDING_WRITES_MULTIPLIER: usize = 4;

/// Default liveness budget for an rcp TCP connection (seconds).
///
/// Detects a vanished peer host in about two minutes while surviving any stall shorter than that.
/// Exposed as `--remote-keepalive-sec`; see [`ConnectionKind`].
pub const DEFAULT_REMOTE_KEEPALIVE_SEC: u64 = 120;

/// Validated capacities used by the remote file-transfer pipeline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResolvedRemoteConcurrency {
    files_in_flight: common::ConcurrencyLimit,
    max_connections: std::num::NonZeroUsize,
    max_pending_files: std::num::NonZeroUsize,
}

impl ResolvedRemoteConcurrency {
    /// Validated per-daemon file-work concurrency ceiling.
    #[must_use]
    pub const fn files_in_flight(self) -> common::ConcurrencyLimit {
        self.files_in_flight
    }

    /// Effective concurrent data-stream ceiling (capped by `files_in_flight`).
    #[must_use]
    pub const fn max_connections(self) -> std::num::NonZeroUsize {
        self.max_connections
    }

    /// Validated maximum number of in-flight pending files (`max_connections × multiplier`).
    #[must_use]
    pub const fn max_pending_files(self) -> std::num::NonZeroUsize {
        self.max_pending_files
    }
}

/// Resolve and validate all capacities that become Tokio semaphores in remote copy.
///
/// # Errors
///
/// Returns an error if the effective stream capacity or pending file capacity overflows `usize`
/// or exceeds [`tokio::sync::Semaphore::MAX_PERMITS`].
pub fn resolve_remote_concurrency(
    files_in_flight: common::ConcurrencyLimit,
    max_connections: std::num::NonZeroUsize,
    pending_writes_multiplier: std::num::NonZeroUsize,
) -> anyhow::Result<ResolvedRemoteConcurrency> {
    let max_connections = effective_max_connections(files_in_flight, max_connections);
    if max_connections.get() > tokio::sync::Semaphore::MAX_PERMITS {
        anyhow::bail!(
            "effective stream capacity {} exceeds the Tokio semaphore maximum {}",
            max_connections,
            tokio::sync::Semaphore::MAX_PERMITS,
        );
    }
    let max_pending_files = max_connections
        .checked_mul(pending_writes_multiplier)
        .context("pending file capacity overflow")?;
    if max_pending_files.get() > tokio::sync::Semaphore::MAX_PERMITS {
        anyhow::bail!(
            "pending file capacity {} exceeds the Tokio semaphore maximum {}",
            max_pending_files,
            tokio::sync::Semaphore::MAX_PERMITS,
        );
    }
    Ok(ResolvedRemoteConcurrency {
        files_in_flight,
        max_connections,
        max_pending_files,
    })
}

/// Intersect the configured data-stream ceiling with the file-work ceiling.
#[must_use]
fn effective_max_connections(
    files_in_flight: common::ConcurrencyLimit,
    configured: std::num::NonZeroUsize,
) -> std::num::NonZeroUsize {
    match files_in_flight.meet(common::ConcurrencyLimit::Limited(configured)) {
        common::ConcurrencyLimit::Limited(value) => value,
        common::ConcurrencyLimit::Unlimited => {
            unreachable!("a finite connection ceiling always makes the intersection finite")
        }
    }
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            port_ranges: None,
            conn_timeout_sec: 15,
            network_profile: NetworkProfile::default(),
            buffer_size: None,
            buffer_retention_limit: None,
            keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
            bandwidth_limit: None,
        }
    }
}

impl TcpConfig {
    /// Get the effective copy buffer size: the explicit one, or the profile's socket buffer size.
    #[must_use]
    pub fn effective_buffer_size(&self) -> usize {
        self.buffer_size
            .unwrap_or_else(|| self.network_profile.socket_buffer_size())
    }
    /// Get the limit for the buffer each side keeps per data connection between files: the
    /// explicit one, or the smaller of the copy buffer and the profile's socket buffer size.
    ///
    /// By default a profile's own copy buffer is therefore kept whole, while a copy buffer raised
    /// above the profile's size is not: keeping that much per connection takes an explicit limit.
    /// This does not change the I/O chunk size.
    ///
    /// Why the whole buffer: with the earlier default of 2 MiB for both profiles, a datacenter file
    /// between 2 MiB and 16 MiB cost each daemon an allocation of its chunk. On a 20-CPU WSL2 host,
    /// over tmpfs and a loopback with 0.35 ms of added round-trip delay, copies of 8 GiB took 12%
    /// less time for 4 MiB files and 7% less for 16 MiB files with whole buffers kept (11% and 5%
    /// without encryption). The price is idle memory: up to this limit for every data connection,
    /// in each daemon.
    #[must_use]
    pub fn effective_buffer_retention_limit(&self) -> usize {
        self.buffer_retention_limit.unwrap_or_else(|| {
            self.effective_buffer_size()
                .min(self.network_profile.socket_buffer_size())
        })
    }
}

/// Connection target identifying a remote SSH host and optional user and port.
#[derive(Debug, PartialEq, Eq, Clone, Hash)]
pub struct SshSession {
    /// Optional SSH username override (`-l`).
    pub user: Option<String>,
    /// Remote hostname, SSH config alias, or IP address (optionally bracketed IPv6).
    pub host: String,
    /// Optional SSH TCP port override (`-p`).
    pub port: Option<u16>,
}

impl SshSession {
    /// Create a session targeting `localhost` with default user and port.
    #[must_use]
    pub fn local() -> Self {
        Self {
            user: None,
            host: "localhost".to_string(),
            port: None,
        }
    }

    /// Return the host spelling accepted by OpenSSH's direct argv interface.
    ///
    /// An IPv6 address that an rcp operand writes in brackets loses them here: OpenSSH takes
    /// brackets in its host argument for characters of a hostname.
    pub(crate) fn openssh_host(&self) -> &str {
        let Some(host) = self
            .host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
        else {
            return &self.host;
        };
        let address = match host.split_once('%') {
            Some((_, "")) => return &self.host,
            Some((address, _scope_id)) => address,
            None => host,
        };
        address
            .parse::<std::net::Ipv6Addr>()
            .map_or(&self.host, |_| host)
    }
}

// re-export is_localhost from common for convenience
pub use common::is_localhost;

/// Host-key verification policy for an SSH master connection.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum HostKeyPolicy {
    /// Inspect `ssh -G` for this host and upgrade OpenSSH's default `ask` (which cannot prompt
    /// under `BatchMode=yes`) to TOFU `accept-new`, while honoring explicit `yes`, `accept-new`,
    /// and `no` settings in `~/.ssh/config`. Fails safe to [`Self::HonorConfig`] if `ssh -G`
    /// fails, and never upgrades when agent forwarding is active.
    #[default]
    AcceptNewOnAsk,
    /// Pass `-o StrictHostKeyChecking=accept-new` directly (resolved from `ask` via `ssh -G`).
    AcceptNew,
    /// Omit `-o StrictHostKeyChecking=...` so the user's configured OpenSSH policy applies
    /// untouched (always used when agent forwarding is active or when `~/.ssh/config` sets an
    /// explicit policy).
    HonorConfig,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SshConnectOptions {
    pub(crate) keepalive_sec: u64,
    pub(crate) agent_forward: AgentForwardMode,
    pub(crate) host_key_policy: HostKeyPolicy,
    /// Optional concrete node IP (`-o HostName=<ip>`) used to pin independent SSH tunnel
    /// connections to a specific backend node while preserving `Host <alias>` config matching.
    pub(crate) hostname_override: Option<std::net::IpAddr>,
}

#[cfg(test)]
pub(crate) async fn setup_ssh_session(
    session: &SshSession,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
    keepalive_sec: u64,
    agent_forward: AgentForwardMode,
) -> anyhow::Result<ManagedSshSession> {
    let host_key_policy = if agent_forward == AgentForwardMode::Off {
        HostKeyPolicy::AcceptNewOnAsk
    } else {
        HostKeyPolicy::HonorConfig
    };
    setup_ssh_session_with_options(
        session,
        preparation,
        deadline,
        SshConnectOptions {
            keepalive_sec,
            agent_forward,
            host_key_policy,
            hostname_override: None,
        },
    )
    .await
}

async fn resolve_effective_host_key_policy(
    session: &SshSession,
    hostname_override: Option<std::net::IpAddr>,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
) -> anyhow::Result<HostKeyPolicy> {
    if preparation.cancellation.is_cancelled() {
        return Err(PreparationContext::cancellation_error());
    }
    let config_timeout = (deadline.0 / 2).min(std::time::Duration::from_secs(5));
    if config_timeout.is_zero() {
        return Ok(HostKeyPolicy::HonorConfig);
    }
    let session_owned = session.clone();
    let cleanup = preparation.cleanup.clone();
    let resolve = tokio::spawn(async move {
        ssh_tunnel::resolve_ssh_config_with_override(
            &session_owned,
            hostname_override,
            config_timeout,
            &cleanup,
        )
        .await
    });
    match preparation
        .run_abortable_with_deadline(
            resolve,
            "SSH config resolution",
            BootstrapDeadline::new(config_timeout),
        )
        .await
    {
        Ok(resolved) => Ok(resolved.host_key_policy()),
        Err(error) => {
            if preparation.cancellation.is_cancelled() {
                Err(error)
            } else {
                tracing::debug!(
                    host = %session.host,
                    "could not resolve StrictHostKeyChecking via `ssh -G` (failing safe to HonorConfig): {error:#}"
                );
                Ok(HostKeyPolicy::HonorConfig)
            }
        }
    }
}

pub(crate) async fn setup_ssh_session_with_options(
    session: &SshSession,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
    mut options: SshConnectOptions,
) -> anyhow::Result<ManagedSshSession> {
    let started = std::time::Instant::now();
    if options.host_key_policy == HostKeyPolicy::AcceptNewOnAsk {
        options.host_key_policy = if options.agent_forward == AgentForwardMode::Off {
            resolve_effective_host_key_policy(
                session,
                options.hostname_override,
                preparation,
                deadline,
            )
            .await?
        } else {
            HostKeyPolicy::HonorConfig
        };
    }
    let remaining = deadline.0.saturating_sub(started.elapsed());
    if remaining.is_zero() {
        anyhow::bail!(
            "SSH session setup timed out after {}",
            humantime::format_duration(deadline.0)
        );
    }
    setup_ssh_session_with_program(
        session,
        preparation,
        std::path::Path::new("ssh"),
        BootstrapDeadline::new(remaining),
        options,
    )
    .await
}

async fn setup_ssh_session_with_program(
    session: &SshSession,
    preparation: &PreparationContext,
    ssh_program: &std::path::Path,
    deadline: BootstrapDeadline,
    options: SshConnectOptions,
) -> anyhow::Result<ManagedSshSession> {
    let session = session.clone();
    let ssh_program = ssh_program.to_path_buf();
    let cleanup = preparation.cleanup.clone();
    let control_directory_exclusions = preparation.control_directory_exclusions.clone();
    let connect = tokio::spawn(async move {
        let control_dir =
            run_disposable_blocking(cleanup.clone(), "rcp-ssh-control-select", move || {
                ssh_control_directory(&control_directory_exclusions)
                    .context("no usable SSH control directory found outside local copy operands")
            })
            .await?;
        launch_ssh_master(&session, &control_dir, &ssh_program, cleanup, options)
            .await
            .context("Failed to establish SSH connection")
    });
    preparation
        .run_abortable_with_deadline(connect, "SSH session setup", deadline)
        .await
}

/// Run filesystem preflight on a disposable OS thread.
///
/// The caller may abandon the receiver at a bootstrap deadline without waiting for an uninterruptible
/// filesystem syscall. These probes launch no process, and a value produced after abandonment is
/// dropped on the worker thread.
async fn run_disposable_blocking<T, F>(
    cleanup: RemoteCleanup,
    thread_name: &'static str,
    operation: F,
) -> anyhow::Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
{
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    cleanup
        .submit_disposable(thread_name, move || {
            let _ = result_tx.send(operation());
        })
        .with_context(|| format!("failed to start {thread_name} worker"))?;
    result_rx
        .await
        .with_context(|| format!("{thread_name} worker exited without a result"))?
}

struct StopSocketProbe(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for StopSocketProbe {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Wait until `inspect` finds the control socket of the SSH multiplex master.
///
/// One worker of its own polls for the whole wait and stops when this future is dropped. The
/// caller's deadline or a cancelled preparation therefore ends the wait without leaving a poller
/// behind, and no filesystem call that could block runs on the runtime.
async fn wait_for_ssh_control_socket<F>(
    cleanup: &RemoteCleanup,
    mut inspect: F,
) -> anyhow::Result<()>
where
    F: FnMut() -> anyhow::Result<bool> + Send + 'static,
{
    let stopped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let _stop_on_exit = StopSocketProbe(stopped.clone());
    run_disposable_blocking(cleanup.clone(), "rcp-ssh-control-inspect", move || {
        // start with short sleeps so freshly created control sockets are noticed quickly without
        // spinning, capping at 10ms for slow/high-RTT handshakes.
        const MAX_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);
        let mut poll_interval = std::time::Duration::from_millis(1);
        while !stopped.load(std::sync::atomic::Ordering::Acquire) {
            if inspect()? {
                return Ok(());
            }
            std::thread::sleep(poll_interval);
            poll_interval = (poll_interval * 2).min(MAX_POLL_INTERVAL);
        }
        Ok(())
    })
    .await
}

/// Launch and retain a foreground OpenSSH subprocess (async piped variant for `ssh -G` / `ssh -S`).
pub(crate) fn ssh_master_launcher_command(
    ssh_program: &std::path::Path,
) -> tokio::process::Command {
    // launch a known-local shell first so resolving the configured SSH program happens inside a
    // child that the bootstrap deadline can kill and reap. Calling Command::new(ssh_program)
    // directly can block the Tokio worker in the parent's synchronous spawn handshake.
    let mut launcher = tokio::process::Command::new("/bin/sh");
    launcher
        .args(["-c", "exec \"$@\"", "rcp-ssh-master"])
        .arg(ssh_program);
    launcher
}

/// Launch and retain a foreground OpenSSH multiplex master (`std::process::Command` variant
/// spawned on `rcp-cleanup-supervisor` with `PR_SET_PDEATHSIG(SIGTERM)` and zero pidfds).
fn ssh_master_std_launcher_command(ssh_program: &std::path::Path) -> std::process::Command {
    let mut launcher = std::process::Command::new("/bin/sh");
    launcher
        .args(["-c", "exec \"$@\"", "rcp-ssh-master"])
        .arg(ssh_program);
    launcher
}

/// Arguments of the retained `ssh -M -N` master.
///
/// The `-o` options are given on the command line so that they win over the user's and the system's
/// SSH configuration. `ForkAfterAuthentication=no` and `ControlPersist=no` keep the master in the
/// foreground as a child of this process, and `ClearAllForwardings=yes` keeps it from colliding
/// with port forwards that the configuration names for the host.
fn ssh_master_args(
    session: &SshSession,
    log: &std::path::Path,
    control_path: &std::path::Path,
    options: SshConnectOptions,
) -> Vec<std::ffi::OsString> {
    let mut args: Vec<std::ffi::OsString> = vec![
        "-E".into(),
        log.as_os_str().to_os_string(),
        "-S".into(),
        control_path.as_os_str().to_os_string(),
        "-M".into(),
        "-N".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "ForkAfterAuthentication=no".into(),
        "-o".into(),
        "ControlPersist=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        "-o".into(),
        "ExitOnForwardFailure=no".into(),
        "-o".into(),
        "GatewayPorts=no".into(),
        "-o".into(),
        "Tunnel=no".into(),
        "-o".into(),
        "PermitLocalCommand=no".into(),
    ];
    // never disable host-key verification with `StrictHostKeyChecking=no`. Only upgrade OpenSSH's
    // interactive `ask` default (resolved via `ssh -G` to `HostKeyPolicy::AcceptNew`) to TOFU
    // `accept-new`, and never when SSH agent forwarding is active or may follow on the same host.
    if options.host_key_policy == HostKeyPolicy::AcceptNew
        && options.agent_forward == AgentForwardMode::Off
    {
        args.push("-o".into());
        args.push("StrictHostKeyChecking=accept-new".into());
    }
    match options.agent_forward {
        AgentForwardMode::Off => {
            args.push("-o".into());
            args.push("ForwardAgent=no".into());
        }
        AgentForwardMode::InheritConfig => {}
        AgentForwardMode::ForceOn => {
            args.push("-o".into());
            args.push("ForwardAgent=yes".into());
        }
    }
    if let Some(ip) = options.hostname_override {
        args.push("-o".into());
        args.push(format!("HostName={ip}").into());
    }
    if let Some((interval, count)) = stdio::ssh_server_alive_params(options.keepalive_sec) {
        args.push("-o".into());
        args.push(format!("ServerAliveInterval={interval}").into());
        args.push("-o".into());
        args.push(format!("ServerAliveCountMax={count}").into());
    } else {
        // override any ServerAliveInterval configured in the user's ~/.ssh/config so
        // --remote-keepalive-sec=0 disables SSH-level liveness probing
        args.push("-o".into());
        args.push("ServerAliveInterval=0".into());
    }
    if let Some(port) = session.port {
        args.push("-p".into());
        args.push(port.to_string().into());
    }
    if let Some(user) = session.user.as_deref() {
        args.push("-l".into());
        args.push(user.into());
    }
    args.push("--".into());
    args.push(session.openssh_host().into());
    args
}

async fn wait_for_std_child_exit(
    child: &mut std::process::Child,
) -> std::io::Result<std::process::ExitStatus> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        tokio::time::sleep(CLEANUP_POLL_INTERVAL).await;
    }
}

async fn launch_ssh_master(
    session: &SshSession,
    control_dir: &std::path::Path,
    ssh_program: &std::path::Path,
    cleanup: RemoteCleanup,
    options: SshConnectOptions,
) -> anyhow::Result<ManagedSshSession> {
    tracing::debug!("Connecting to SSH destination: {}", session.host);
    tracing::debug!("Using SSH control directory: {}", control_dir.display());
    let control_dir = control_dir.to_path_buf();
    let directory = run_disposable_blocking(cleanup.clone(), "rcp-ssh-control-create", move || {
        let mut temp = tempfile::Builder::new();
        temp.prefix(".ssh-connection");
        temp.tempdir_in(control_dir)
            .context("failed to create SSH control directory")
    })
    .await?;
    // transfer the persisted TempDir synchronously into one SupervisedSshMaster before the spawn
    // await so every cancellation path (before, during, or after supervisor spawn) kills/reaps the
    // child BEFORE removing the control directory
    let control_directory = directory.path().to_path_buf();
    let log = control_directory.join("log");
    let control_path = control_directory.join("master");
    let mut launcher = ssh_master_std_launcher_command(ssh_program);
    launcher
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .args(ssh_master_args(session, &log, &control_path, options));
    let master = cleanup.supervise_control_directory(directory.keep());
    let mut preparing = cleanup
        .spawn_supervised_ssh_master(launcher, master)
        .await
        .context("failed to launch SSH multiplex master")?;
    {
        let socket_path = control_path.clone();
        let socket_ready = wait_for_ssh_control_socket(&cleanup, move || {
            socket_path
                .try_exists()
                .context("failed to inspect SSH multiplex control socket")
        });
        tokio::pin!(socket_ready);
        tokio::select! {
            biased;
            status = wait_for_std_child_exit(preparing.launcher_mut()) => {
                let status = status.context("failed to wait for SSH multiplex master")?;
                let diagnostic_path = log.clone();
                let diagnostic = run_disposable_blocking(
                    cleanup.clone(),
                    "rcp-ssh-log-read",
                    move || Ok(std::fs::read_to_string(diagnostic_path).unwrap_or_default()),
                )
                .await?;
                anyhow::bail!(
                    "SSH multiplex master exited with {status}: {}",
                    diagnostic.trim()
                );
            }
            result = &mut socket_ready => {
                result?;
            }
        }
    }
    // use the native multiplex client so every remote command opens the retained control socket
    // directly. The process backend synchronously spawns a fresh local `ssh` executable for each
    // command, which would create an uninterruptible pre-deadline PATH/exec window.
    let session =
        openssh::Session::resume_mux(control_path.into_boxed_path(), Some(log.into_boxed_path()));
    let effective_host_key_policy = if options.host_key_policy == HostKeyPolicy::AcceptNew
        && options.agent_forward == AgentForwardMode::Off
    {
        HostKeyPolicy::AcceptNew
    } else {
        HostKeyPolicy::HonorConfig
    };
    Ok(preparing.into_managed(session, effective_host_key_policy, cleanup))
}

/// Where to put the SSH connection-multiplexing socket.
///
/// `openssh` defaults this to `$XDG_STATE_HOME`, else `$HOME/.local/state`, and the resulting
/// socket path is subject to `sockaddr_un`'s 108-byte `sun_path` limit -- a limit that counts the
/// terminating NUL, the `/.ssh-connectionXXXXXX/master` the library appends, AND the further
/// `.XXXXXXXXXXXXXXXX` that ssh(1) itself appends while creating the socket before renaming it.
/// That leaves only about 48 bytes for `$HOME`, and exceeding it fails with ssh's rather opaque
/// `unix_listener: path "..." too long for Unix domain socket`, which names neither `$HOME` nor
/// rcp. (Kept as an inline span rather than an indented block: rustdoc reads an indented block as
/// a doctest, and a doctest on a private item is denied by the workspace rustdoc lints.)
///
/// 48 bytes is not a comfortable margin: container workspaces, network homes and CI checkout paths
/// routinely run longer.
///
/// Candidates are tried in order and the first genuinely usable one wins:
///
/// 1. `$XDG_RUNTIME_DIR` -- typically `/run/user/<uid>`, ~14 bytes, and semantically the right
///    home for a runtime socket: per-user, mode 0700, cleared when the session ends.
/// 2. `std::env::temp_dir()` -- honours `TMPDIR`, so it follows a sandbox that redirects it.
/// 3. `/tmp` -- for when `TMPDIR` itself points somewhere long or unusable.
/// 4. `$XDG_STATE_HOME` -- the first location used by `openssh`'s own default.
/// 5. `$HOME` -- a shorter final fallback when the state directory is absent or unusable.
///
/// Falling through the list is the point rather than a nicety: the environments named above as
/// motivation -- containers, CI runners, `su` sessions -- are exactly the ones that tend NOT to set
/// `$XDG_RUNTIME_DIR`, so stopping at step 1 would have left the intended beneficiaries on the very
/// `$HOME`-derived path this exists to avoid. The state candidate preserves the library's first
/// fallback, while the shorter home alternative remains available when its `.local/state` path
/// would be unusable. The launcher creates the socket directory through `tempfile`, which makes it
/// mode 0700, so a shared parent is still private. Candidates inside a canonical local operand are
/// deliberately excluded: an unreapable SSH master requires its private directory to survive until
/// process exit, so that directory must not appear inside a copied tree. Remote-only operands impose
/// no such exclusion, regardless of the master's working directory. The filesystem root is also
/// omitted because no absolute socket candidate could otherwise be selected.
///
/// Returns `None` only when none of the candidates can safely hold a control socket; callers then
/// fail before launching SSH rather than selecting a path known to be broken.
fn ssh_control_directory(excluded_roots: &[std::path::PathBuf]) -> Option<std::path::PathBuf> {
    select_ssh_control_directory_from_environment(
        std::env::var_os("XDG_RUNTIME_DIR").map(Into::into),
        std::env::temp_dir(),
        std::path::PathBuf::from("/tmp"),
        std::env::var_os("XDG_STATE_HOME").map(Into::into),
        std::env::var_os("HOME").map(Into::into),
        excluded_roots,
    )
}

fn select_ssh_control_directory_from_environment(
    runtime_dir: Option<std::path::PathBuf>,
    temp_dir: std::path::PathBuf,
    system_temp_dir: std::path::PathBuf,
    state_dir: Option<std::path::PathBuf>,
    home: Option<std::path::PathBuf>,
    excluded_roots: &[std::path::PathBuf],
) -> Option<std::path::PathBuf> {
    let mut candidates = Vec::with_capacity(5);
    candidates.extend(runtime_dir);
    candidates.push(temp_dir);
    candidates.push(system_temp_dir);
    candidates.extend(state_dir);
    candidates.extend(home);
    let excluded_roots: Vec<_> = excluded_roots
        .iter()
        .filter_map(|path| {
            std::fs::canonicalize(path)
                .ok()
                .or_else(|| std::path::absolute(path).ok())
        })
        .filter(|path| path.parent().is_some())
        .collect();
    select_ssh_control_directory(candidates.into_iter().filter(|candidate| {
        excluded_roots.is_empty()
            || std::fs::canonicalize(candidate).is_ok_and(|candidate| {
                excluded_roots
                    .iter()
                    .all(|excluded_root| !candidate.starts_with(excluded_root))
            })
    }))
}

fn select_ssh_control_directory(
    candidates: impl IntoIterator<Item = std::path::PathBuf>,
) -> Option<std::path::PathBuf> {
    candidates
        .into_iter()
        .find(|dir| control_dir_is_usable(dir))
}

/// Longest socket path `sockaddr_un` can hold, counting the terminating NUL.
const SUN_PATH_MAX: usize = 108;

/// What gets appended to the control directory before the socket finally exists:
///
/// - `/.ssh-connectionXXXXXX` (22) -- the private dir our launcher makes via `tempfile`
/// - `/master` (7) -- the `ControlPath` itself
/// - `.XXXXXXXXXXXXXXXX` (17) -- the temporary name ssh(1) creates it under before renaming
const CONTROL_PATH_SUFFIX: usize = 22 + 7 + 17;

/// Whether `dir` can actually host the control socket: short enough to leave room for everything
/// appended to it, and writable by us.
///
/// Both halves matter. Length is the original bug. Writability is what makes the candidate list
/// above mean anything -- a directory that merely *exists* is not enough, and `$XDG_RUNTIME_DIR`
/// surviving into a `su`/`sudo -u` session while pointing at the original user's `/run/user/<uid>`
/// is a common way to get one that is present but unusable. Without this check we would select it
/// confidently and fail, instead of moving on to `/tmp`.
fn control_dir_is_usable(dir: &std::path::Path) -> bool {
    if dir.as_os_str().is_empty() || !dir.is_dir() {
        return false;
    }
    if dir.as_os_str().len() + CONTROL_PATH_SUFFIX >= SUN_PATH_MAX {
        tracing::debug!(
            "skipping SSH control directory {}: too long to hold the socket path",
            dir.display()
        );
        return false;
    }
    // probe rather than inspect the mode: ownership, ACLs and read-only mounts all decide this,
    // and creating a directory is exactly what `openssh` is about to do anyway.
    match tempfile::Builder::new()
        .prefix(".rcp-control-probe-")
        .tempdir_in(dir)
    {
        Ok(probe) => {
            drop(probe);
            true
        }
        Err(error) => {
            tracing::debug!(
                "skipping SSH control directory {}: not writable: {:#}",
                dir.display(),
                &error
            );
            false
        }
    }
}

/// Retrieve a remote home directory with a caller-selected bootstrap timeout.
///
/// # Errors
///
/// Returns an error if establishing the SSH session or querying the remote `HOME` directory fails
/// or exceeds `bootstrap_timeout`.
#[instrument(skip(cleanup, local_operand_roots))]
pub async fn get_remote_home_for_session_with_timeout(
    session: &SshSession,
    cleanup: &RemoteCleanup,
    bootstrap_timeout: std::time::Duration,
    keepalive_sec: u64,
    local_operand_roots: &[std::path::PathBuf],
) -> anyhow::Result<std::path::PathBuf> {
    let preparation = PreparationContext::uncancelled(cleanup.clone())
        .with_control_directory_exclusions(local_operand_roots.to_vec().into());
    let deadline = BootstrapDeadline::new(bootstrap_timeout);
    let ssh_session = setup_ssh_session_with_options(
        session,
        &preparation,
        deadline,
        SshConnectOptions {
            keepalive_sec,
            agent_forward: AgentForwardMode::Off,
            host_key_policy: HostKeyPolicy::AcceptNewOnAsk,
            hostname_override: None,
        },
    )
    .await?;
    let home = get_remote_home_with_context(&ssh_session, &preparation, deadline).await?;
    Ok(std::path::PathBuf::from(home))
}

const EXEC_LOG_READ_GRACE: std::time::Duration = std::time::Duration::from_millis(500);
const RCPD_EXIT_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Extra slack beyond `DIAL9_SHUTDOWN_TIMEOUT` so `rcpd` finishes runtime teardown plus
/// offline `dial9` symbolization/compression before the master times out waiting for exit.
const RCPD_DIAL9_EXIT_WAIT_MARGIN: std::time::Duration = std::time::Duration::from_secs(5);

fn rcpd_exit_wait_timeout(rcpd_config: &protocol::RcpdConfig) -> std::time::Duration {
    if rcpd_config.dial9.is_some() {
        RCPD_EXIT_WAIT_TIMEOUT + common::DIAL9_SHUTDOWN_TIMEOUT + RCPD_DIAL9_EXIT_WAIT_MARGIN
    } else {
        RCPD_EXIT_WAIT_TIMEOUT
    }
}

/// Close any untaken stdio pipes and wait for a remote `rcpd` process to exit.
///
/// Always joins the bounded stderr collector so teardown neither detaches tasks nor drops
/// diagnostics on failure or timeout.
///
/// # Errors
///
/// Returns an error if waiting on the child process fails, the process does not exit before its
/// teardown timeout, or `rcpd` exits with a non-zero status.
#[instrument(skip(process))]
pub async fn wait_for_rcpd_process(process: RcpdProcess) -> anyhow::Result<()> {
    let RcpdProcess {
        stdin,
        stdout,
        child,
        stderr_drain,
        exit_wait_timeout,
        ..
    } = process;
    // drop untaken stdio pipes before waiting so the daemon always observes stdin EOF even when
    // teardown runs before attaching master↔rcpd stream handlers
    drop(stdin);
    drop(stdout);
    let exec_log = child.exec_log_path().map(std::path::Path::to_path_buf);
    // keep the session alive while reading the bounded diagnostic tail on failure/timeout so
    // dropping the final ManagedSshSession clone cannot race SshMasterReaper's directory removal;
    // supervised directory cleanup owns file removal on every path
    let session = child.session();
    let cleanup = session.as_ref().map(ManagedSshSession::cleanup);
    tracing::info!("Waiting on rcpd server on: {:?}", child);
    // closing the child's stdin is the daemon watchdog signal. Always join the stderr collector,
    // even when waiting fails, so teardown neither detaches tasks nor loses bounded diagnostics.
    let wait = tokio::time::timeout(exit_wait_timeout, child.wait()).await;
    let stderr = finish_rcpd_output_drain(stderr_drain, "stderr").await;
    let status = match wait {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            return Err(error).context("Failed to wait for rcpd process");
        }
        Err(error) => {
            let ssh_log =
                read_exec_log_bounded(cleanup, exec_log.as_deref(), EXEC_LOG_READ_GRACE).await;
            return match ssh_log {
                Some(ssh_log) => Err(error).context(format!(
                    "Timeout waiting for rcpd process to exit (ssh log: {ssh_log})"
                )),
                None => Err(error).context("Timeout waiting for rcpd process to exit"),
            };
        }
    };
    if !status.success() {
        let ssh_log =
            read_exec_log_bounded(cleanup, exec_log.as_deref(), EXEC_LOG_READ_GRACE).await;
        let ssh_log_section = match ssh_log {
            Some(ssh_log) => format!("\nssh log:\n{ssh_log}"),
            None => String::new(),
        };
        return Err(anyhow!(
            "rcpd command failed on remote host, status code: {:?}\nstderr:\n{}{ssh_log_section}",
            status.code(),
            stderr.rendered()
        ));
    }
    if let Some(error) = stderr.read_error {
        tracing::debug!("rcpd stderr collector failed after startup: {error:#}");
    }
    if stderr.truncated {
        tracing::debug!("rcpd stderr diagnostic tail was truncated after live forwarding");
    }
    drop(session);
    Ok(())
}

fn read_bounded_file_tail_blocking(
    path: &std::path::Path,
    limit: usize,
) -> std::io::Result<CapturedOutput> {
    use std::io::Read as _;
    let mut file = std::fs::File::open(path)?;
    let mut output = CapturedOutput::default();
    let mut chunk = [0_u8; 8192];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => break,
            Ok(bytes_read) => {
                output.truncated |=
                    retain_bounded_tail(&mut output.bytes, &chunk[..bytes_read], limit);
            }
            Err(error) => {
                output.read_error = Some(error);
                break;
            }
        }
    }
    Ok(output)
}

/// Read the tail of an `ssh -E` log for a diagnostic, on a disposable worker and for at most
/// `budget`. A log that cannot be read in that time is left out of the diagnostic.
async fn read_exec_log_bounded(
    cleanup: Option<RemoteCleanup>,
    path: Option<&std::path::Path>,
    budget: std::time::Duration,
) -> Option<String> {
    let cleanup = cleanup?;
    let path = path?.to_path_buf();
    let captured = match tokio::time::timeout(
        budget,
        run_disposable_blocking(cleanup, "rcp-ssh-exec-log-read", move || {
            read_bounded_file_tail_blocking(&path, DIAGNOSTIC_CAPTURE_LIMIT)
                .map_err(anyhow::Error::from)
        }),
    )
    .await
    {
        Ok(Ok(captured)) => captured,
        Ok(Err(error)) => {
            tracing::debug!("could not read local ssh -E diagnostic log: {error:#}");
            return None;
        }
        Err(_) => {
            tracing::debug!(
                "reading local ssh -E diagnostic log timed out after {}; omitting ssh log",
                humantime::format_duration(budget)
            );
            return None;
        }
    };
    let rendered = common::format_startup_diagnostic(None, captured.rendered().trim());
    (!rendered.is_empty()).then_some(rendered)
}

async fn finish_rcpd_output_drain(
    task: AbortOnDropTask<CapturedOutput>,
    stream: &'static str,
) -> CapturedOutput {
    match tokio::time::timeout(RCPD_OUTPUT_DRAIN_GRACE, task.join()).await {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            tracing::debug!("rcpd {stream} collector task failed: {error:#}");
            CapturedOutput::default()
        }
        Err(_) => {
            tracing::debug!("rcpd {stream} collector did not finish during drain grace");
            CapturedOutput::default()
        }
    }
}

/// Escape a string for safe use in POSIX shell single quotes
///
/// Wraps the string in single quotes and escapes any single quotes within
pub(crate) fn shell_escape(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// Marker error used when a remote host has no usable HOME directory.
#[derive(Debug)]
struct RemoteHomeUnavailable(String);

impl std::fmt::Display for RemoteHomeUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for RemoteHomeUnavailable {}

/// Validate and retrieve the HOME directory on a remote host.
///
/// The lookup rejects an unset or empty HOME so callers cannot accidentally construct paths such
/// as `/.cache/rcp/bin/rcpd-{version}`.
///
/// # Errors
///
/// Returns an error when the lookup fails or HOME is unset or empty.
async fn get_remote_home_with_context<S: SshSessionOwner>(
    session: &S,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
) -> anyhow::Result<String> {
    if let Ok(home_override) = std::env::var("RCP_REMOTE_HOME_OVERRIDE")
        && !home_override.is_empty()
    {
        return Ok(home_override);
    }
    let mut command = openssh::Session::to_command(session.clone(), "sh");
    command.arg("-c").arg("echo \"${HOME:?HOME not set}\"");
    run_remote_home_probe(command, preparation, deadline).await
}

async fn run_remote_home_probe<S: SshSessionOwner>(
    command: openssh::OwningCommand<S>,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
) -> anyhow::Result<String> {
    let output = preparation
        .remote_output(command, "remote HOME lookup", deadline)
        .await
        .context("failed to check HOME environment variable on remote host")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::Error::new(RemoteHomeUnavailable(format!(
            "HOME environment variable is not set on remote host\n\
            \n\
            stderr: {stderr}\n\
            \n\
            The HOME environment variable is required for remote ~ expansion and rcpd deployment.\n\
            Please ensure your SSH configuration preserves environment variables."
        ))));
    }

    let home = String::from_utf8_lossy(&output.stdout).trim().to_string();

    if home.is_empty() {
        return Err(anyhow::Error::new(RemoteHomeUnavailable(
            "HOME environment variable is empty on remote host\n\
            \n\
            The HOME environment variable is required for remote ~ expansion and rcpd deployment.\n\
            Please ensure your SSH configuration sets HOME correctly."
                .to_string(),
        )));
    }

    Ok(home)
}

#[cfg(test)]
mod shell_escape_tests {
    use super::*;

    #[test]
    fn test_shell_escape_simple() {
        assert_eq!(shell_escape("simple"), "'simple'");
    }

    #[test]
    fn test_shell_escape_with_spaces() {
        assert_eq!(shell_escape("path with spaces"), "'path with spaces'");
    }

    #[test]
    fn test_shell_escape_with_single_quote() {
        // single quote becomes: close quote, escaped quote, open quote
        assert_eq!(
            shell_escape("path'with'quotes"),
            r"'path'\''with'\''quotes'"
        );
    }

    #[test]
    fn test_shell_escape_injection_attempt() {
        // attempt to inject command
        assert_eq!(shell_escape("foo; rm -rf /"), "'foo; rm -rf /'");
        // the semicolon is now safely quoted and won't execute
    }

    #[test]
    fn test_shell_escape_special_chars() {
        assert_eq!(shell_escape("$PATH && echo pwned"), "'$PATH && echo pwned'");
        // special chars are safely quoted
    }
}

trait DiscoverySession {
    fn test_executable<'a>(
        &'a self,
        path: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'a>>;
    fn find_in_path<'a>(
        &'a self,
        binary: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'a>,
    >;
    fn remote_home<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'a>,
    >;
}

struct RealDiscoverySession<'a, S> {
    session: &'a S,
    preparation: &'a PreparationContext,
    deadline: BootstrapDeadline,
}

impl<S: SshSessionOwner> DiscoverySession for RealDiscoverySession<'_, S> {
    fn test_executable<'b>(
        &'b self,
        path: &'b str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'b>>
    {
        Box::pin(async move {
            let mut command = openssh::Session::to_command(self.session.clone(), "sh");
            command
                .arg("-c")
                .arg(format!("test -x {}", shell_escape(path)));
            let output = self
                .preparation
                .remote_output(command, "remote executable discovery", self.deadline)
                .await?;
            Ok(output.status.success())
        })
    }
    fn find_in_path<'b>(
        &'b self,
        binary: &'b str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'b>,
    > {
        Box::pin(async move {
            let mut command = openssh::Session::to_command(self.session.clone(), "sh");
            command
                .arg("-c")
                .arg(RCPD_PATH_DISCOVERY_SCRIPT)
                .arg("rcp-path-discovery")
                .arg(binary);
            let output = self
                .preparation
                .remote_output(command, "remote PATH discovery", self.deadline)
                .await?;
            if output.status.success() {
                let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
                if !path.is_empty() {
                    return Ok(Some(path));
                }
            }
            Ok(None)
        })
    }
    fn remote_home<'b>(
        &'b self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'b>,
    > {
        Box::pin(async move {
            match get_remote_home_with_context(self.session, self.preparation, self.deadline).await
            {
                Ok(home) => Ok(Some(home)),
                Err(error) if error.downcast_ref::<RemoteHomeUnavailable>().is_some() => Ok(None),
                Err(error) => Err(error),
            }
        })
    }
}

/// Discover rcpd binary on remote host
///
/// Searches in the following order:
/// 1. Explicit path (if provided)
/// 2. Same directory as local rcp binary
/// 3. PATH (via the shell's `command -v rcpd`)
/// 4. Deployed cache directory (~/.cache/rcp/bin/rcpd-{version})
///
/// The cache is checked last as it contains auto-deployed binaries and should
/// only be used as a fallback after checking user-installed locations.
///
/// Returns the path to rcpd if found, otherwise an error
async fn discover_rcpd_path<S: SshSessionOwner>(
    session: &S,
    explicit_path: Option<&str>,
    preparation: &PreparationContext,
    deadline: BootstrapDeadline,
) -> anyhow::Result<String> {
    let real_session = RealDiscoverySession {
        session,
        preparation,
        deadline,
    };
    discover_rcpd_path_internal(&real_session, explicit_path, None).await
}

async fn discover_rcpd_path_internal<S: DiscoverySession + ?Sized>(
    session: &S,
    explicit_path: Option<&str>,
    current_exe_override: Option<std::path::PathBuf>,
) -> anyhow::Result<String> {
    let local_version = crate::version::ProtocolVersion::current();
    // try explicit path first
    if let Some(path) = explicit_path {
        tracing::debug!("Trying explicit rcpd path: {}", path);
        if session.test_executable(path).await? {
            tracing::info!("Found rcpd at explicit path: {}", path);
            return Ok(path.to_string());
        }
        // explicit path was provided but not found - return error immediately
        // don't fall back to other discovery methods
        return Err(anyhow::anyhow!(
            "rcpd binary not found or not executable at explicit path: {path}"
        ));
    }
    // try same directory as local rcp binary
    if let Ok(current_exe) = current_exe_override.map_or_else(std::env::current_exe, Ok)
        && let Some(bin_dir) = current_exe.parent()
    {
        let path = bin_dir.join("rcpd").display().to_string();
        tracing::debug!("Trying same directory as rcp: {}", path);
        if session.test_executable(&path).await? {
            tracing::info!("Found rcpd in same directory as rcp: {}", path);
            return Ok(path);
        }
    }
    // try PATH
    tracing::debug!("Trying to find rcpd in PATH");
    if let Some(path) = session.find_in_path("rcpd").await? {
        tracing::info!("Found rcpd in PATH: {}", path);
        return Ok(path);
    }
    // try deployed cache directory as last resort (reuse already-deployed binaries)
    // if HOME is not set, skip cache check
    let cache_path = if let Some(home) = session.remote_home().await? {
        let path = format!("{}/.cache/rcp/bin/rcpd-{}", home, local_version.cache_tag());
        tracing::debug!("Trying deployed cache path: {}", path);
        if session.test_executable(&path).await? {
            tracing::info!("Found rcpd in deployed cache: {}", path);
            return Ok(path);
        }
        Some(path)
    } else {
        tracing::debug!("HOME not set on remote host, skipping cache directory check");
        None
    };
    // build error message with what we searched
    let mut searched = vec![];
    searched.push("- Same directory as local rcp binary".to_string());
    searched.push("- PATH (via 'command -v rcpd')".to_string());
    if let Some(path) = cache_path.as_ref() {
        searched.push(format!("- Deployed cache: {path}"));
    } else {
        searched.push("- Deployed cache: (skipped, HOME not set)".to_string());
    }
    Err(anyhow::anyhow!(
        "rcpd binary not found on remote host\n\
        \n\
        Searched in:\n\
        {}\n\
        \n\
        Options:\n\
        - Use automatic deployment: rcp --auto-deploy-rcpd ...\n\
        - Install a matching build of rcpd on the remote host: {RCPD_INSTALL_GUIDE}\n\
        - Specify explicit path: rcp --rcpd-path=/path/to/rcpd ...",
        searched.join("\n")
    ))
}

const RCPD_INSTALL_GUIDE: &str =
    "https://github.com/wykurz/rcp/blob/main/docs/remote_copy.md#version-mismatch-error";

/// Try to discover rcpd and check version compatibility
///
/// Combines discovery and version checking into one function for cleaner error handling.
/// Returns the path to a compatible rcpd if found, or an error describing the problem.
async fn try_discover_and_check_version<S: SshSessionOwner>(
    session: &S,
    explicit_path: Option<&str>,
    remote_host: &str,
    preparation: &PreparationContext,
    version_probe_timeout: std::time::Duration,
) -> anyhow::Result<String> {
    // discover rcpd binary on remote host
    let rcpd_path = discover_rcpd_path(
        session,
        explicit_path,
        preparation,
        BootstrapDeadline::new(version_probe_timeout),
    )
    .await?;
    // check version compatibility
    check_rcpd_version(
        session,
        &rcpd_path,
        remote_host,
        preparation,
        version_probe_timeout,
    )
    .await?;
    Ok(rcpd_path)
}

/// Check version compatibility between local rcp and remote rcpd
///
/// Returns Ok if versions are compatible, Err with detailed message if not
async fn check_rcpd_version<S: SshSessionOwner>(
    session: &S,
    rcpd_path: &str,
    remote_host: &str,
    preparation: &PreparationContext,
    version_probe_timeout: std::time::Duration,
) -> anyhow::Result<()> {
    let local_version = crate::version::ProtocolVersion::current();

    tracing::debug!("Checking rcpd version on remote host: {}", remote_host);

    // run rcpd --protocol-version on remote (call binary directly, no shell)
    let mut command = openssh::Session::to_command(session.clone(), rcpd_path.to_string());
    command.arg("--protocol-version");
    let operation = format!("rcpd --protocol-version probe on remote host '{remote_host}'");
    let output = preparation
        .remote_output(
            command,
            &operation,
            BootstrapDeadline::new(version_probe_timeout),
        )
        .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow::anyhow!(
            "rcpd --protocol-version failed on remote host '{remote_host}'\n\
            \n\
            stderr: {stderr}\n\
            \n\
            This may indicate an old version of rcpd that does not support --protocol-version.\n\
            Install a matching build of rcpd on the remote host: {RCPD_INSTALL_GUIDE}"
        ));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let remote_version = crate::version::ProtocolVersion::from_json(stdout.trim())
        .context("Failed to parse rcpd version JSON from remote host")?;

    tracing::info!(
        "Local version: {}, Remote version: {}",
        local_version,
        remote_version
    );

    if !local_version.is_compatible_with(&remote_version) {
        return Err(rcpd_version_mismatch_error(
            &local_version,
            &remote_version,
            remote_host,
        ));
    }

    Ok(())
}

fn rcpd_version_mismatch_error(
    local_version: &version::ProtocolVersion,
    remote_version: &version::ProtocolVersion,
    remote_host: &str,
) -> anyhow::Error {
    let local_release = local_version.crate_version();
    let remedy = if local_release == remote_version.crate_version() {
        "The package release is already the same. Install an rcpd from a matching build, or use \
         --auto-deploy-rcpd with a compatible local daemon."
            .to_string()
    } else {
        format!(
            "If the local rcp was installed from crates.io, run on the remote host:\n\
             RUSTFLAGS='--cfg tokio_unstable' cargo install --locked rcp-tools-rcp --version {}\n\
             Otherwise install an rcpd from a matching build, or use --auto-deploy-rcpd \
             with a compatible local daemon.",
            shell_escape(local_release)
        )
    };
    anyhow::anyhow!(
        "rcpd version mismatch\n\
         \n\
         Local:  rcp {local_version}\n\
         Remote: rcpd {remote_version} on host '{remote_host}'\n\
         \n\
         The full protocol versions must match, including the +w compatibility revision.\n\
         {remedy}\n\
         Verify the selected rcpd with --protocol-version. See {RCPD_INSTALL_GUIDE}"
    )
}

/// Readiness metadata received from rcpd after startup.
#[expect(
    missing_copy_implementations,
    reason = "contains a 32-byte fingerprint (56 bytes total); prefer explicit clones over implicit stack copies"
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RcpdReadiness {
    /// TLS certificate fingerprint for source↔destination mTLS (`None` if encryption disabled).
    pub fingerprint: Option<tls::Fingerprint>,
    /// Logical file-work ceiling resolved by this daemon.
    pub files_in_flight: common::ConcurrencyLimit,
    /// Effective data-stream count resolved by this daemon.
    pub max_connections: std::num::NonZeroUsize,
}

/// Format the first stderr record emitted by a successfully started rcpd.
#[must_use]
pub fn format_rcpd_readiness(
    fingerprint: Option<&tls::Fingerprint>,
    concurrency: ResolvedRemoteConcurrency,
) -> String {
    let fingerprint = fingerprint.map_or_else(|| "-".to_string(), tls::fingerprint_to_hex);
    let files_in_flight = match concurrency.files_in_flight() {
        common::ConcurrencyLimit::Unlimited => "unlimited".to_string(),
        common::ConcurrencyLimit::Limited(value) => value.to_string(),
    };
    format!(
        "RCP_READY {} {} {}",
        fingerprint,
        files_in_flight,
        concurrency.max_connections(),
    )
}

/// Parse the version-sensitive first stderr record emitted by rcpd.
fn parse_rcpd_readiness(line: &str) -> anyhow::Result<RcpdReadiness> {
    fn parse_files_in_flight(token: &str) -> anyhow::Result<common::ConcurrencyLimit> {
        if token == "unlimited" {
            return Ok(common::ConcurrencyLimit::Unlimited);
        }
        let value = token
            .parse::<usize>()
            .with_context(|| format!("invalid file limit in rcpd readiness record: {token}"))?;
        let value = std::num::NonZeroUsize::new(value).with_context(|| {
            format!("invalid zero file limit in rcpd readiness record: {token}")
        })?;
        Ok(common::ConcurrencyLimit::Limited(value))
    }
    let (kind, rest) = line
        .split_once(' ')
        .context("rcpd readiness record is missing its fields")?;
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let (fingerprint, files_token, connections_token) = match (kind, parts.as_slice()) {
        ("RCP_READY", ["-", files, connections]) => (None, files, connections),
        ("RCP_READY", [fingerprint, files, connections]) => (
            Some(tls::fingerprint_from_hex(fingerprint).with_context(|| {
                format!("invalid fingerprint in RCP_READY line: {fingerprint}")
            })?),
            files,
            connections,
        ),
        ("RCP_READY", _) => anyhow::bail!("invalid RCP_READY line from rcpd: {line}"),
        _ => anyhow::bail!("unexpected output from rcpd (expected RCP_READY): {line}"),
    };
    let files_in_flight = parse_files_in_flight(files_token)?;
    let max_connections = connections_token.parse::<usize>().with_context(|| {
        format!("invalid effective stream count in rcpd readiness record: {connections_token}")
    })?;
    let max_connections = std::num::NonZeroUsize::new(max_connections).with_context(|| {
        format!("invalid zero stream count in rcpd readiness record: {connections_token}")
    })?;
    Ok(RcpdReadiness {
        fingerprint,
        files_in_flight,
        max_connections,
    })
}

#[derive(Debug)]
struct RcpdStartupRefusal(String);

impl std::fmt::Display for RcpdStartupRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RcpdStartupRefusal {}

/// Parse a daemon's startup record.
///
/// An `RCP_ERROR` record becomes an error with the daemon's own diagnostic as a cause of its own,
/// below "rcpd refused startup". Every other line has to be a readiness record.
fn parse_rcpd_startup_record(line: &str) -> anyhow::Result<RcpdReadiness> {
    let refusal_token = RCPD_STARTUP_ERROR_PREFIX.trim_end();
    let diagnostic = if line == refusal_token {
        Some("")
    } else {
        line.strip_prefix(RCPD_STARTUP_ERROR_PREFIX)
    };
    if let Some(diagnostic) = diagnostic {
        let diagnostic = diagnostic.trim();
        if diagnostic.is_empty() {
            anyhow::bail!("rcpd refused startup without a diagnostic");
        }
        return Err(anyhow::Error::new(RcpdStartupRefusal(
            diagnostic.to_string(),
        )))
        .context("rcpd refused startup");
    }
    parse_rcpd_readiness(line)
}

/// Read and parse the first stderr startup record (`RCP_READY` or `RCP_ERROR`) emitted by `rcpd`.
///
/// Enforces the 64 KiB startup record limit and rejects non-UTF-8 or unexpected preamble lines.
///
/// # Errors
///
/// Returns an error if reading fails, EOF occurs before any record, the record exceeds the 64 KiB
/// limit or is not valid UTF-8, `rcpd` emitted an `RCP_ERROR` refusal, or the `RCP_READY` line is
/// malformed.
pub async fn read_rcpd_startup_record<R>(reader: &mut R) -> anyhow::Result<RcpdReadiness>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    use tokio::io::AsyncBufReadExt;
    let mut bytes = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .await
            .context("failed to read readiness record from rcpd")?;
        if available.is_empty() {
            if bytes.is_empty() {
                anyhow::bail!("rcpd exited before writing a readiness record");
            }
            break;
        }
        let newline = available.iter().position(|byte| *byte == b'\n');
        let take = newline.map_or(available.len(), |index| index + 1);
        if bytes.len().saturating_add(take) > RCPD_STARTUP_RECORD_LIMIT {
            anyhow::bail!(
                "rcpd readiness record exceeds the {RCPD_STARTUP_RECORD_LIMIT}-byte limit"
            );
        }
        bytes.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            break;
        }
    }
    let line = String::from_utf8(bytes).context("rcpd readiness record is not valid UTF-8")?;
    let line = line.trim();
    tracing::debug!("rcpd readiness line: {line}");
    parse_rcpd_startup_record(line)
}

/// Controls whether SSH agent forwarding is requested when spawning a remote `rcpd` process.
///
/// The `openssh` crate's native mux client always leaves `want_agent_fwd = false` on
/// `MUX_C_NEW_SESSION`, so when agent forwarding is needed (3-host SSH copies where destination
/// `rcpd` authenticates to source via a forwarded agent) we spawn `rcpd` through `ssh -S` so
/// OpenSSH enables `SSH_AUTH_SOCK` inside the remote daemon.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AgentForwardMode {
    /// Default fast path: spawn `rcpd` directly over the native OpenSSH mux client (no agent
    /// forwarding).
    #[default]
    Off,
    /// Spawn via `ssh -S <control_path>` without overriding `ForwardAgent`, honoring the user's
    /// `~/.ssh/config` `ForwardAgent` directive.
    InheritConfig,
    /// Spawn via `ssh -S <control_path> -o ForwardAgent=yes` (matching `--ssh-forward-agent`).
    ForceOn,
}

enum RcpdChild {
    Mux(openssh::Child<ManagedSshSession>),
    SshProcess {
        child: ManagedChildProcess,
        exec_log: std::path::PathBuf,
        // retain the multiplex master for the lifetime of the `ssh -S` client process
        session: ManagedSshSession,
    },
}

impl std::fmt::Debug for RcpdChild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Mux(child) => f.debug_tuple("Mux").field(child).finish(),
            Self::SshProcess { child, .. } => f
                .debug_struct("SshProcess")
                .field("id", &child.id())
                .finish(),
        }
    }
}

impl RcpdChild {
    fn exec_log_path(&self) -> Option<&std::path::Path> {
        match self {
            Self::Mux(_) => None,
            Self::SshProcess { exec_log, .. } => Some(exec_log.as_path()),
        }
    }

    fn session(&self) -> Option<ManagedSshSession> {
        match self {
            Self::Mux(_) => None,
            Self::SshProcess { session, .. } => Some(session.clone()),
        }
    }

    async fn wait(self) -> anyhow::Result<std::process::ExitStatus> {
        match self {
            Self::Mux(child) => Ok(child.wait().await?),
            Self::SshProcess { mut child, .. } => Ok(child.wait().await?),
        }
    }

    fn take_stdout(&mut self) -> Option<streams::BoxedRead> {
        let stdout: streams::BoxedRead = match self {
            Self::Mux(child) => Box::new(child.stdout().take()?),
            Self::SshProcess { child, .. } => Box::new(child.child_mut().stdout.take()?),
        };
        Some(stdout)
    }

    fn take_stdin(&mut self) -> Option<streams::BoxedWrite> {
        let stdin: streams::BoxedWrite = match self {
            Self::Mux(child) => Box::new(child.stdin().take()?),
            Self::SshProcess { child, .. } => Box::new(child.child_mut().stdin.take()?),
        };
        Some(stdin)
    }

    fn take_stderr(&mut self) -> Option<streams::BoxedRead> {
        let stderr: streams::BoxedRead = match self {
            Self::Mux(child) => Box::new(child.stderr().take()?),
            Self::SshProcess { child, .. } => Box::new(child.child_mut().stderr.take()?),
        };
        Some(stderr)
    }
}

/// Result of starting an rcpd process.
///
/// Dropping it closes any untaken SSH stdio pipes, closes the SSH child channel, and aborts the
/// owned stderr collector.
pub struct RcpdProcess {
    /// Stdin pipe to the remote daemon until taken by the master control loop.
    stdin: Option<streams::BoxedWrite>,
    /// Stdout pipe from the remote daemon until taken by the master stdout demux loop.
    stdout: Option<streams::BoxedRead>,
    /// SSH child process handle.
    child: RcpdChild,
    /// Readiness metadata reported by the daemon (optional TLS fingerprint and concurrency limits).
    pub readiness: RcpdReadiness,
    /// Handle for the bounded stderr collector.
    stderr_drain: AbortOnDropTask<CapturedOutput>,
    /// Bounded wait for the remote `rcpd` process to exit after closing stdin.
    exit_wait_timeout: std::time::Duration,
}

impl std::fmt::Debug for RcpdProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RcpdProcess")
            .field("has_stdin", &self.stdin.is_some())
            .field("has_stdout", &self.stdout.is_some())
            .field("child", &self.child)
            .field("readiness", &self.readiness)
            .field("stderr_drain", &self.stderr_drain)
            .field("exit_wait_timeout", &self.exit_wait_timeout)
            .finish()
    }
}

impl RcpdProcess {
    /// Take ownership of the daemon's SSH stdin and stdout pipes for binary master↔rcpd framing.
    ///
    /// # Errors
    ///
    /// Returns an error if the pipes have already been taken.
    pub fn take_stdio(&mut self) -> anyhow::Result<(streams::BoxedWrite, streams::BoxedRead)> {
        let (Some(stdin), Some(stdout)) = (self.stdin.take(), self.stdout.take()) else {
            anyhow::bail!("rcpd stdio pipes have already been taken");
        };
        Ok((stdin, stdout))
    }
}

/// Authenticated SSH multiplex session paired with a verified remote `rcpd` binary path.
#[derive(Clone, Debug)]
pub struct PreparedRcpd {
    session: ManagedSshSession,
    rcpd_path: String,
    remote: SshSession,
    agent_forward: AgentForwardMode,
}

/// Destination SSH multiplex master authenticated up front under its configured
/// `StrictHostKeyChecking` policy before any source SSH connection can update `known_hosts`.
///
/// Retained across optional remote `~` HOME expansion and handed directly to
/// [`prepare_rcpd_endpoints_with_timeout`] so destination setup reuses the verified master
/// session without a second handshake.
#[derive(Debug)]
pub struct PreauthenticatedDestination {
    session: ManagedSshSession,
    remote: SshSession,
    agent_forward: AgentForwardMode,
}

impl PreauthenticatedDestination {
    /// Authenticate the destination SSH master under its configured `StrictHostKeyChecking`
    /// policy before any source SSH connection starts.
    ///
    /// The foreground `ssh -M -N` master opens no session channel, and subsequent bootstrap
    /// commands (remote `~` HOME lookup, `rcpd` discovery, peer identity probing) run over the
    /// native OpenSSH mux protocol with agent forwarding disabled.
    ///
    /// # Errors
    ///
    /// Returns an error if establishing or authenticating the destination SSH multiplex master
    /// fails or exceeds `bootstrap_timeout`.
    #[instrument(skip(cleanup, local_operand_roots))]
    pub async fn connect(
        session: &SshSession,
        cleanup: &RemoteCleanup,
        bootstrap_timeout: std::time::Duration,
        keepalive_sec: u64,
        local_operand_roots: &[std::path::PathBuf],
        agent_forward: AgentForwardMode,
    ) -> anyhow::Result<Self> {
        let preparation = PreparationContext::uncancelled(cleanup.clone())
            .with_control_directory_exclusions(local_operand_roots.to_vec().into());
        let deadline = BootstrapDeadline::new(bootstrap_timeout);
        let managed = setup_ssh_session_with_options(
            session,
            &preparation,
            deadline,
            SshConnectOptions {
                keepalive_sec,
                agent_forward,
                host_key_policy: HostKeyPolicy::HonorConfig,
                hostname_override: None,
            },
        )
        .await?;
        Ok(Self {
            session: managed,
            remote: session.clone(),
            agent_forward,
        })
    }

    /// Retrieve the destination's remote `HOME` directory over the already-authenticated master
    /// session without opening a second SSH connection or forwarding the SSH agent.
    ///
    /// # Errors
    ///
    /// Returns an error if querying the remote `HOME` directory over the session fails or exceeds
    /// `bootstrap_timeout`.
    pub async fn get_remote_home_with_timeout(
        &self,
        bootstrap_timeout: std::time::Duration,
    ) -> anyhow::Result<std::path::PathBuf> {
        let preparation = PreparationContext::uncancelled(self.session.cleanup());
        let deadline = BootstrapDeadline::new(bootstrap_timeout);
        let home = get_remote_home_with_context(&self.session, &preparation, deadline).await?;
        Ok(std::path::PathBuf::from(home))
    }
}

/// Prepare two endpoints with a caller-selected remote bootstrap timeout.
///
/// # Errors
///
/// Returns an error if `preauthenticated_destination` does not match `destination` or
/// `destination_agent_forward`, or if SSH setup, `rcpd` discovery, compatibility verification, or
/// optional auto-deployment fails or times out on either endpoint.
#[expect(
    clippy::too_many_arguments,
    reason = "public endpoint bootstrap entrypoint wiring caller-supplied session, deploy, timeout, keepalive, and pre-auth parameters"
)]
pub async fn prepare_rcpd_endpoints_with_timeout(
    source: &SshSession,
    destination: &SshSession,
    explicit_rcpd_path: Option<&str>,
    auto_deploy_rcpd: bool,
    cleanup: &RemoteCleanup,
    bootstrap_timeout: std::time::Duration,
    keepalive_sec: u64,
    local_operand_roots: &[std::path::PathBuf],
    destination_agent_forward: AgentForwardMode,
    preauthenticated_destination: Option<PreauthenticatedDestination>,
) -> anyhow::Result<(PreparedRcpd, PreparedRcpd)> {
    let existing_dest_session = if let Some(preauth) = preauthenticated_destination {
        anyhow::ensure!(
            preauth.remote == *destination && preauth.agent_forward == destination_agent_forward,
            "pre-authenticated destination session does not match endpoint parameters"
        );
        Some(preauth.session)
    } else {
        None
    };
    let control_directory_exclusions: std::sync::Arc<[std::path::PathBuf]> =
        local_operand_roots.to_vec().into();
    if source == destination {
        let dest_prepared = prepare_rcpd_with_context(
            source,
            explicit_rcpd_path,
            auto_deploy_rcpd,
            PreparationContext::uncancelled(cleanup.clone())
                .with_control_directory_exclusions(control_directory_exclusions),
            bootstrap_timeout,
            keepalive_sec,
            destination_agent_forward,
            existing_dest_session,
        )
        .await?;
        let mut source_prepared = dest_prepared.clone();
        source_prepared.agent_forward = AgentForwardMode::Off;
        return Ok((source_prepared, dest_prepared));
    }
    let source_control_directory_exclusions = control_directory_exclusions.clone();
    join_remote_preparations(
        cleanup,
        move |preparation| {
            prepare_rcpd_with_context(
                source,
                explicit_rcpd_path,
                auto_deploy_rcpd,
                preparation.with_control_directory_exclusions(source_control_directory_exclusions),
                bootstrap_timeout,
                keepalive_sec,
                AgentForwardMode::Off,
                None,
            )
        },
        move |preparation| {
            prepare_rcpd_with_context(
                destination,
                explicit_rcpd_path,
                auto_deploy_rcpd,
                preparation.with_control_directory_exclusions(control_directory_exclusions),
                bootstrap_timeout,
                keepalive_sec,
                destination_agent_forward,
                existing_dest_session,
            )
        },
    )
    .await
}

/// Await both preparations after the first intrinsic error cancels its peer.
///
/// Every production endpoint path receives a [`PreparationContext`], so awaiting both preserves
/// cleanup ownership without allowing an uncancellable peer to hide the first error indefinitely.
pub(crate) async fn join_remote_preparations<
    Source,
    Destination,
    SourceFuture,
    DestinationFuture,
    S,
    D,
>(
    cleanup: &RemoteCleanup,
    source: Source,
    destination: Destination,
) -> anyhow::Result<(S, D)>
where
    Source: FnOnce(PreparationContext) -> SourceFuture,
    Destination: FnOnce(PreparationContext) -> DestinationFuture,
    SourceFuture: std::future::Future<Output = anyhow::Result<S>>,
    DestinationFuture: std::future::Future<Output = anyhow::Result<D>>,
    S: Send + 'static,
    D: Send + 'static,
{
    const SOURCE: u8 = 1;
    const DESTINATION: u8 = 2;

    fn take_error_and_defer_success<T: Send + 'static>(
        cleanup: &RemoteCleanup,
        result: anyhow::Result<T>,
    ) -> Option<anyhow::Error> {
        match result {
            Ok(value) => {
                // successful preparation values are generic and may own blocking destructors; keep
                // their disposal off the endpoint coordinator and independent of Tokio shutdown
                cleanup.defer_drop(value, "rcp-preparation-dispose");
                None
            }
            Err(error) => Some(error),
        }
    }

    async fn prepare<Prepare, PrepareFuture, Prepared>(
        prepare: Prepare,
        preparation: PreparationContext,
        first_failure: std::sync::Arc<std::sync::atomic::AtomicU8>,
        endpoint: u8,
    ) -> anyhow::Result<Prepared>
    where
        Prepare: FnOnce(PreparationContext) -> PrepareFuture,
        PrepareFuture: std::future::Future<Output = anyhow::Result<Prepared>>,
    {
        let cancellation = preparation.cancellation.clone();
        let result = prepare(preparation).await;
        if result.is_err()
            && first_failure
                .compare_exchange(
                    0,
                    endpoint,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                )
                .is_ok()
        {
            cancellation.cancel();
        }
        result
    }

    let cancellation = tokio_util::sync::CancellationToken::new();
    let first_failure = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(0));
    let source_preparation = prepare(
        source,
        PreparationContext::new(cancellation.clone(), cleanup.clone()),
        first_failure.clone(),
        SOURCE,
    );
    let destination_preparation = prepare(
        destination,
        PreparationContext::new(cancellation, cleanup.clone()),
        first_failure.clone(),
        DESTINATION,
    );
    let (source, destination) = tokio::join!(source_preparation, destination_preparation);
    match (source, destination) {
        (Ok(source), Ok(destination)) => Ok((source, destination)),
        (source, destination) => {
            let source_error = take_error_and_defer_success(cleanup, source);
            let destination_error = take_error_and_defer_success(cleanup, destination);
            let error = if first_failure.load(std::sync::atomic::Ordering::SeqCst) == DESTINATION {
                destination_error.or(source_error)
            } else {
                source_error.or(destination_error)
            }
            .expect("an error outcome must retain at least one error");
            Err(error)
        }
    }
}

/// Prepare one endpoint: a session to the host, and the path of an `rcpd` there that this build can
/// talk to.
///
/// Every step waits at most `bootstrap_timeout` and ends early when the preparation of the other
/// endpoint fails:
///
/// 1. Open the SSH session, unless the caller hands in one that it has already authenticated.
/// 2. Discover an `rcpd` on the host and ask it for its protocol version
///    ([`try_discover_and_check_version`]).
/// 3. When none is compatible and deployment is allowed, find a compatible local binary, deploy it
///    (see [`deploy`]), and ask the published path for its protocol version as well. Where a binary
///    lies or what its file is called is never taken as proof that it is compatible.
/// 4. Remove all but the newest cached versions. A failure of this step is logged and does not
///    fail the preparation.
#[instrument(skip(preparation, existing_session))]
#[expect(
    clippy::too_many_arguments,
    reason = "internal per-endpoint bootstrap helper threading session, deploy, context, timeout, keepalive, and optional pre-auth handle"
)]
async fn prepare_rcpd_with_context(
    session: &SshSession,
    explicit_rcpd_path: Option<&str>,
    auto_deploy_rcpd: bool,
    preparation: PreparationContext,
    bootstrap_timeout: std::time::Duration,
    keepalive_sec: u64,
    agent_forward: AgentForwardMode,
    existing_session: Option<ManagedSshSession>,
) -> anyhow::Result<PreparedRcpd> {
    tracing::info!("Preparing rcpd server on: {:?}", session);
    let remote_host = &session.host;
    let ssh_session = if let Some(existing) = existing_session {
        preparation.ensure_active()?;
        existing
    } else {
        let host_key_policy = if agent_forward == AgentForwardMode::Off {
            HostKeyPolicy::AcceptNewOnAsk
        } else {
            HostKeyPolicy::HonorConfig
        };
        setup_ssh_session_with_options(
            session,
            &preparation,
            BootstrapDeadline::new(bootstrap_timeout),
            SshConnectOptions {
                keepalive_sec,
                agent_forward,
                host_key_policy,
                hostname_override: None,
            },
        )
        .await?
    };
    let rcpd_path = match try_discover_and_check_version(
        &ssh_session,
        explicit_rcpd_path,
        remote_host,
        &preparation,
        bootstrap_timeout,
    )
    .await
    {
        Ok(path) => path,
        Err(error) => {
            preparation.ensure_active()?;
            if !auto_deploy_rcpd {
                return Err(error);
            }
            tracing::info!("rcpd unavailable or incompatible, attempting auto-deployment");
            let local_rcpd = deploy::find_local_rcpd_binary_with_context(&preparation)
                .await
                .context("failed to find local rcpd binary for deployment")?;
            tracing::info!("Found local rcpd binary at {}", local_rcpd.display());
            let local_version = crate::version::ProtocolVersion::current();
            let deployed_path = deploy::deploy_rcpd_with_context(
                &ssh_session,
                &local_rcpd,
                &local_version.cache_tag(),
                remote_host,
                &preparation,
                bootstrap_timeout,
            )
            .await
            .context("failed to deploy rcpd to remote host")?;
            check_rcpd_version(
                &ssh_session,
                &deployed_path,
                remote_host,
                &preparation,
                bootstrap_timeout,
            )
            .await
            .with_context(|| {
                format!("deployed rcpd at {deployed_path} failed compatibility verification")
            })?;
            tracing::info!("Successfully deployed rcpd to {deployed_path}");
            match deploy::cleanup_old_versions_with_context(
                &ssh_session,
                3,
                &preparation,
                bootstrap_timeout,
            )
            .await
            {
                Ok(()) => {}
                Err(_) if preparation.cancellation.is_cancelled() => {
                    return Err(PreparationContext::cancellation_error());
                }
                Err(error) => {
                    tracing::warn!("failed to cleanup old versions (non-fatal): {error:#}");
                }
            }
            deployed_path
        }
    };
    preparation.ensure_active()?;
    Ok(PreparedRcpd {
        session: ssh_session,
        rcpd_path,
        remote: session.clone(),
        agent_forward,
    })
}

const PEER_IDENTITY_PROBE_SCRIPT: &str = r#"printf 'RCP_PEER\t%s\t%s\t%s\t%s\n' "$(uname -n 2>/dev/null || true)" "$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)" "$(readlink /proc/self/ns/net 2>/dev/null || true)" "${SSH_CONNECTION:-}""#;

fn parse_peer_identity_probe_output(
    stdout: &str,
) -> anyhow::Result<(protocol::PeerIdentity, Option<std::net::SocketAddr>)> {
    let tagged_line = stdout
        .lines()
        .rev()
        .find_map(|line| line.trim_end_matches('\r').strip_prefix("RCP_PEER\t"))
        .context("peer identity probe output missing RCP_PEER record")?;
    let fields: Vec<&str> = tagged_line.split('\t').collect();
    if fields.len() != 4 {
        anyhow::bail!(
            "peer identity probe returned {} fields (expected 4)",
            fields.len()
        );
    }
    let hostname = fields[0].trim().to_owned();
    if hostname.is_empty() {
        anyhow::bail!("peer identity probe returned empty hostname");
    }
    let boot_id = Some(fields[1].trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let net_ns = Some(fields[2].trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let ssh_endpoint = protocol::parse_ssh_connection_server_addr(fields[3].trim());
    let identity = protocol::PeerIdentity {
        hostname,
        boot_id,
        net_ns,
        ssh_server_port: ssh_endpoint.map(|addr| addr.port()),
    };
    Ok((identity, ssh_endpoint))
}

/// Probe the remote peer's [`protocol::PeerIdentity`] and concrete `SSH_CONNECTION` server
/// endpoint over an already-established [`ManagedSshSession`] (one mux round-trip).
pub(crate) async fn probe_peer_identity_and_endpoint(
    session: &ManagedSshSession,
    timeout: std::time::Duration,
) -> anyhow::Result<(protocol::PeerIdentity, Option<std::net::SocketAddr>)> {
    let mut command = openssh::Session::to_command(session.clone(), "sh");
    command.args(["-c", PEER_IDENTITY_PROBE_SCRIPT]);
    let output = PreparationContext::uncancelled(session.cleanup())
        .remote_output(
            command,
            "SSH peer identity probe",
            BootstrapDeadline::new(timeout),
        )
        .await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!(
            "SSH peer identity probe failed with {}: {}",
            output.status,
            stderr.trim()
        );
    }
    let stdout = String::from_utf8(output.stdout)
        .context("SSH peer identity probe output was not valid UTF-8")?;
    parse_peer_identity_probe_output(&stdout)
}

/// Arguments of an `ssh -S` client that starts `rcpd` through the retained master.
/// [`AgentForwardMode`] says when this takes the place of the native multiplex client.
///
/// `-E` sends what the local `ssh` has to say to a private log: the stderr of this client carries
/// the daemon's `RCP_READY` record and must hold nothing else before it.
fn ssh_mux_exec_args(
    session: &SshSession,
    control_path: &std::path::Path,
    exec_log: &std::path::Path,
    agent_forward: AgentForwardMode,
    rcpd_path: &str,
    rcpd_args: &[String],
) -> Vec<std::ffi::OsString> {
    let mut args: Vec<std::ffi::OsString> = vec![
        "-E".into(),
        exec_log.as_os_str().to_os_string(),
        "-S".into(),
        control_path.as_os_str().to_os_string(),
        "-T".into(),
        "-o".into(),
        "BatchMode=yes".into(),
        "-o".into(),
        "ControlMaster=no".into(),
        "-o".into(),
        "ControlPersist=no".into(),
        "-o".into(),
        "ForkAfterAuthentication=no".into(),
        "-o".into(),
        "ClearAllForwardings=yes".into(),
        // shield the framed stdio channel and RCP_READY stderr handshake from user ~/.ssh/config
        // directives, and fail closed instead of opening a fresh TCP session if the control socket
        // disappeared before connect
        "-o".into(),
        "ForwardX11=no".into(),
        "-o".into(),
        "StdinNull=no".into(),
        "-o".into(),
        "SessionType=default".into(),
        "-o".into(),
        "RemoteCommand=none".into(),
        "-o".into(),
        "PermitLocalCommand=no".into(),
        "-o".into(),
        "LogLevel=ERROR".into(),
        "-o".into(),
        "ProxyCommand=false".into(),
    ];
    match agent_forward {
        AgentForwardMode::Off => {
            args.push("-o".into());
            args.push("ForwardAgent=no".into());
        }
        AgentForwardMode::InheritConfig => {}
        AgentForwardMode::ForceOn => {
            args.push("-o".into());
            args.push("ForwardAgent=yes".into());
        }
    }
    if let Some(port) = session.port {
        args.push("-p".into());
        args.push(port.to_string().into());
    }
    if let Some(user) = session.user.as_deref() {
        args.push("-l".into());
        args.push(user.into());
    }
    let remote_command = std::iter::once(rcpd_path)
        .chain(rcpd_args.iter().map(String::as_str))
        .map(shell_escape)
        .collect::<Vec<_>>()
        .join(" ");
    args.push("--".into());
    args.push(session.openssh_host().into());
    args.push(remote_command.into());
    args
}

impl PreparedRcpd {
    /// Open `1..=requested_tunnels` SSH port forwards reusing this prepared master session as
    /// tunnel #1 and spawning up to `requested_tunnels - 1` verified extra tunnels in parallel.
    ///
    /// # Errors
    ///
    /// Returns an error if opening the primary SSH port forward on this session fails or exceeds
    /// `timeout`.
    #[expect(
        clippy::too_many_arguments,
        reason = "public SSH tunnel opener wiring direction, target endpoints, tunnel count, peer identity, timeouts, and cleanup scope"
    )]
    pub async fn open_ssh_tunnels(
        &self,
        direction: ssh_tunnel::ForwardDirection,
        target_control: std::net::SocketAddr,
        target_data: Option<std::net::SocketAddr>,
        requested_tunnels: usize,
        address_family: ssh_tunnel::SshAddressFamily,
        expected_peer: Option<&protocol::PeerIdentity>,
        node_endpoint: Option<std::net::SocketAddr>,
        keepalive_sec: u64,
        timeout: std::time::Duration,
        cleanup: &RemoteCleanup,
        local_operand_roots: &[std::path::PathBuf],
    ) -> anyhow::Result<ssh_tunnel::SshTunnelSet> {
        ssh_tunnel::SshTunnelSet::open_on_existing_session(
            direction,
            &self.session,
            &self.remote,
            target_control,
            target_data,
            requested_tunnels,
            address_family,
            expected_peer,
            node_endpoint,
            keepalive_sec,
            timeout,
            cleanup,
            local_operand_roots,
        )
        .await
    }

    /// Probe the peer identity and concrete `SSH_CONNECTION` server endpoint of this prepared
    /// session over its existing multiplex control socket.
    ///
    /// # Errors
    ///
    /// Returns an error if running or parsing the remote identity probe fails or exceeds
    /// `timeout`.
    pub async fn probe_peer_identity(
        &self,
        timeout: std::time::Duration,
    ) -> anyhow::Result<(protocol::PeerIdentity, Option<std::net::SocketAddr>)> {
        probe_peer_identity_and_endpoint(&self.session, timeout).await
    }

    /// Disable agent forwarding before spawning `rcpd` when peer verification confirms the
    /// endpoints are co-located on the same host and do not need 3-host SSH forwarding.
    pub fn disable_agent_forward(&mut self) {
        self.agent_forward = AgentForwardMode::Off;
    }

    async fn spawn_rcpd_child(
        &self,
        rcpd_args: Vec<String>,
        startup_deadline: BootstrapDeadline,
    ) -> anyhow::Result<RcpdChild> {
        match self.agent_forward {
            AgentForwardMode::Off => {
                let mut cmd = openssh::Session::to_command(self.session.clone(), &self.rcpd_path);
                cmd.args(rcpd_args);
                // configure stdin/stdout/stderr: stdin and stdout carry the framed master↔rcpd
                // control and tracing protocol, while stderr carries the initial RCP_READY record
                // and diagnostic text
                cmd.stdin(openssh::Stdio::piped());
                cmd.stdout(openssh::Stdio::piped());
                cmd.stderr(openssh::Stdio::piped());
                let spawn = tokio::spawn(async move {
                    cmd.spawn()
                        .await
                        .context("Failed to spawn rcpd command")
                        .map(RcpdChild::Mux)
                });
                PreparationContext::uncancelled(self.session.cleanup())
                    .run_abortable_with_deadline(spawn, "spawning rcpd command", startup_deadline)
                    .await
            }
            AgentForwardMode::InheritConfig | AgentForwardMode::ForceOn => {
                let control_path = self.session.control_path();
                let exec_log = self.session.alloc_exec_log_path();
                let ssh_args = ssh_mux_exec_args(
                    &self.remote,
                    &control_path,
                    &exec_log,
                    self.agent_forward,
                    &self.rcpd_path,
                    &rcpd_args,
                );
                let retained_session = self.session.clone();
                let cleanup = self.session.cleanup();
                let spawn = tokio::spawn(async move {
                    let mut cmd = ssh_master_launcher_command(std::path::Path::new("ssh"));
                    cmd.kill_on_drop(true)
                        .stdin(std::process::Stdio::piped())
                        .stdout(std::process::Stdio::piped())
                        .stderr(std::process::Stdio::piped())
                        .args(ssh_args);
                    let child = cmd
                        .spawn()
                        .context("Failed to spawn rcpd command via ssh")?;
                    Ok(RcpdChild::SshProcess {
                        child: ManagedChildProcess::new(child, cleanup),
                        exec_log,
                        session: retained_session,
                    })
                });
                PreparationContext::uncancelled(self.session.cleanup())
                    .run_abortable_with_deadline(spawn, "spawning rcpd command", startup_deadline)
                    .await
            }
        }
    }

    /// Spawn `rcpd` on the prepared remote host and wait for its `RCP_READY` startup record.
    ///
    /// # Errors
    ///
    /// Returns an error if spawning the remote process fails, waiting for `RCP_READY` times out or
    /// fails (including an `RCP_ERROR` refusal), or the child stdio pipes are unavailable.
    pub async fn spawn(
        &self,
        rcpd_config: &protocol::RcpdConfig,
        bind_ip: Option<&str>,
        role: protocol::RcpdRole,
    ) -> anyhow::Result<RcpdProcess> {
        tracing::info!("Starting prepared rcpd server on: {}", self.remote.host);
        let session = &self.remote;
        // build the exact remote argv once so execution and the stable diagnostic cannot drift
        let mut rcpd_args = vec!["--role".to_string(), role.to_string()];
        rcpd_args.extend(rcpd_config.to_args());
        if let Some(ip) = bind_ip {
            rcpd_args.push("--bind-ip".to_string());
            rcpd_args.push(ip.to_string());
        }
        tracing::info!(
            "Will run remote rcpd: path={:?} role={} agent_forward={:?} args={:?}",
            self.rcpd_path,
            role,
            self.agent_forward,
            rcpd_args
        );
        let startup_deadline = BootstrapDeadline::new(std::time::Duration::from_secs(
            rcpd_config.remote_copy_conn_timeout_sec,
        ));
        let mut child = self.spawn_rcpd_child(rcpd_args, startup_deadline).await?;
        // read readiness metadata from rcpd's stderr
        // format: "RCP_READY <hex_fp|-> <F> <E>"
        let Some(stderr) = child.take_stderr() else {
            let error = anyhow::anyhow!("rcpd stderr not available");
            let diagnostic = reap_failed_rcpd(child, &session.host, None).await;
            return Err(attach_startup_diagnostic(error, diagnostic));
        };
        let mut stderr_reader = tokio::io::BufReader::new(stderr);
        let startup = startup_deadline
            .run(
                "waiting for rcpd readiness record",
                read_rcpd_startup_record(&mut stderr_reader),
            )
            .await;
        let readiness = match startup {
            Ok(readiness) => readiness,
            Err(error) => {
                let diagnostic = reap_failed_rcpd(child, &session.host, Some(stderr_reader)).await;
                return Err(attach_startup_diagnostic(error, diagnostic));
            }
        };
        let Some(stdin) = child.take_stdin() else {
            let error = anyhow::anyhow!("rcpd stdin not available");
            let diagnostic = reap_failed_rcpd(child, &session.host, Some(stderr_reader)).await;
            return Err(attach_startup_diagnostic(error, diagnostic));
        };
        let Some(stdout) = child.take_stdout() else {
            drop(stdin);
            let error = anyhow::anyhow!("rcpd stdout not available");
            let diagnostic = reap_failed_rcpd(child, &session.host, Some(stderr_reader)).await;
            return Err(attach_startup_diagnostic(error, diagnostic));
        };
        // drain stderr concurrently so the daemon cannot block on a full pipe; retain only a
        // bounded tail for completion diagnostics (stdout is owned by the binary protocol demux)
        let stderr_drain = AbortOnDropTask::new(tokio::spawn(drain_rcpd_output(
            stderr_reader,
            session.host.clone(),
            "stderr",
        )));
        tracing::info!(
            "rcpd ready on {} (tls_cert={})",
            session.host,
            readiness.fingerprint.is_some()
        );
        Ok(RcpdProcess {
            stdin: Some(stdin),
            stdout: Some(stdout),
            child,
            readiness,
            stderr_drain,
            exit_wait_timeout: rcpd_exit_wait_timeout(rcpd_config),
        })
    }
}

fn attach_startup_diagnostic(error: anyhow::Error, diagnostic: Option<String>) -> anyhow::Error {
    match diagnostic {
        Some(diagnostic) => error.context(format!("rcpd startup output: {diagnostic}")),
        None => error,
    }
}

/// Reap a daemon that failed to start and collect what it still has to say.
///
/// The child, the rest of its stdout and stderr, and the wait for its exit, which closes its stdin,
/// are all owned by one future that gets [`FAILED_RCPD_REAP_GRACE`]. When the grace runs out or the
/// caller is cancelled, that future is dropped: the child and its pipes go with it and the SSH
/// session is released. No task is left behind that still owns them.
async fn reap_failed_rcpd(
    mut child: RcpdChild,
    host: &str,
    stderr_reader: Option<tokio::io::BufReader<streams::BoxedRead>>,
) -> Option<String> {
    let stdout_reader = child.take_stdout();
    let exec_log = child.exec_log_path().map(std::path::Path::to_path_buf);
    let session = child.session();
    let cleanup = session.as_ref().map(ManagedSshSession::cleanup);
    let reaper = async move {
        let stdout = async move {
            match stdout_reader {
                Some(stdout) => drain_bounded_output(stdout, DIAGNOSTIC_CAPTURE_LIMIT).await,
                None => CapturedOutput::default(),
            }
        };
        let stderr = async move {
            match stderr_reader {
                Some(stderr) => drain_bounded_output(stderr, DIAGNOSTIC_CAPTURE_LIMIT).await,
                None => CapturedOutput::default(),
            }
        };
        let (status, stdout, stderr) = tokio::join!(child.wait(), stdout, stderr);
        anyhow::Ok((status?, stdout, stderr))
    };
    let result = tokio::time::timeout(FAILED_RCPD_REAP_GRACE, reaper).await;
    let ssh_log = read_exec_log_bounded(cleanup, exec_log.as_deref(), EXEC_LOG_READ_GRACE).await;
    drop(session);
    match result {
        Ok(Ok((status, stdout, stderr))) => {
            tracing::debug!(
                host,
                status = ?status.code(),
                "reaped rcpd after failed startup"
            );
            format_failed_rcpd_output(
                stdout.rendered().as_bytes(),
                &stderr.rendered(),
                ssh_log.as_deref(),
            )
        }
        Ok(Err(error)) => {
            tracing::debug!(host, "failed to reap rcpd after startup error: {error:#}");
            format_failed_rcpd_output(&[], "", ssh_log.as_deref())
        }
        Err(_) => {
            tracing::debug!(
                host,
                "rcpd did not exit within the startup cleanup grace; released its SSH child and output pipes"
            );
            format_failed_rcpd_output(&[], "", ssh_log.as_deref())
        }
    }
}

fn format_failed_rcpd_output(stdout: &[u8], stderr: &str, ssh_log: Option<&str>) -> Option<String> {
    let stdout = String::from_utf8_lossy(stdout);
    let stdout = common::format_startup_diagnostic(None, stdout.trim());
    let stderr = common::format_startup_diagnostic(None, stderr.trim());
    let mut parts = Vec::new();
    if !stdout.is_empty() {
        parts.push(format!("stdout: {stdout}"));
    }
    if !stderr.is_empty() {
        parts.push(format!("stderr: {stderr}"));
    }
    if let Some(ssh_log) = ssh_log
        && !ssh_log.is_empty()
    {
        parts.push(format!("ssh log: {ssh_log}"));
    }
    (!parts.is_empty()).then(|| parts.join("; "))
}

// ============================================================================
// ip address detection
// ============================================================================

fn get_local_ip(explicit_bind_ip: Option<&str>) -> anyhow::Result<std::net::IpAddr> {
    // if explicit IP provided, validate and use it
    let allow_ipv6_loopback_fallback = if let Some(ip_str) = explicit_bind_ip {
        let ip = ip_str
            .parse::<std::net::IpAddr>()
            .with_context(|| format!("invalid IP address: {ip_str}"))?;
        match ip {
            std::net::IpAddr::V4(ipv4) if !ipv4.is_unspecified() => {
                tracing::debug!("using explicit bind IP: {}", ipv4);
                return Ok(std::net::IpAddr::V4(ipv4));
            }
            std::net::IpAddr::V4(_) => {
                // wildcard 0.0.0.0 binds all interfaces, so advertise an auto-detected concrete IP
                tracing::debug!(
                    "explicit bind IP is wildcard 0.0.0.0; auto-detecting concrete IPv4 address"
                );
                false
            }
            std::net::IpAddr::V6(ipv6) if ipv6.is_unspecified() => {
                // wildcard :: binds dual-stack interfaces (used by auto mode under IPv6 SSH);
                // prefer an auto-detected concrete IPv4 for direct TCP and fall back to ::1 on
                // IPv6-only hosts so SSH fallback still receives a valid listener address
                tracing::debug!(
                    "explicit bind IP is wildcard ::; auto-detecting concrete IPv4 address with ::1 fallback"
                );
                true
            }
            std::net::IpAddr::V6(_) => {
                anyhow::bail!(
                    "IPv6 address not supported for binding (got {ip}). \
                     TCP endpoints bind to 0.0.0.0 (IPv4 only)"
                );
            }
        }
    } else {
        false
    };
    // auto-detection: try kernel routing first
    if let Some(ipv4) = try_ipv4_via_kernel_routing() {
        return Ok(std::net::IpAddr::V4(ipv4));
    }
    // fallback to interface enumeration
    tracing::debug!("routing-based detection failed, falling back to interface enumeration");
    let interfaces = collect_ipv4_interfaces().context("Failed to enumerate network interfaces")?;
    if let Some(ipv4) = choose_best_ipv4(&interfaces) {
        tracing::debug!("using IPv4 address from interface scan: {}", ipv4);
        return Ok(std::net::IpAddr::V4(ipv4));
    }
    if allow_ipv6_loopback_fallback {
        tracing::debug!("no IPv4 interfaces found for wildcard :: listener; falling back to ::1");
        return Ok(std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST));
    }
    anyhow::bail!("No IPv4 interfaces found (TCP endpoints require IPv4 as they bind to 0.0.0.0)")
}

fn try_ipv4_via_kernel_routing() -> Option<std::net::Ipv4Addr> {
    // strategy: ask the kernel which interface it would use by connecting to RFC1918 targets.
    // these addresses never leave the local network but still exercise the routing table.
    let private_ips = ["10.0.0.1:80", "172.16.0.1:80", "192.168.1.1:80"];
    for addr_str in &private_ips {
        let addr = addr_str
            .parse::<std::net::SocketAddr>()
            .expect("hardcoded socket addresses are valid");
        let socket = match std::net::UdpSocket::bind("0.0.0.0:0") {
            Ok(socket) => socket,
            Err(err) => {
                tracing::debug!(?err, "failed to bind UDP socket for routing detection");
                continue;
            }
        };
        if let Err(err) = socket.connect(addr) {
            tracing::debug!(?err, "connect() failed for routing target {}", addr);
            continue;
        }
        match socket.local_addr() {
            Ok(std::net::SocketAddr::V4(local_addr)) => {
                let ipv4 = *local_addr.ip();
                if !ipv4.is_loopback() && !ipv4.is_unspecified() {
                    tracing::debug!(
                        "using IPv4 address from kernel routing (via {}): {}",
                        addr,
                        ipv4
                    );
                    return Some(ipv4);
                }
            }
            Ok(_) => {
                tracing::debug!("kernel routing returned IPv6 despite IPv4 bind, ignoring");
            }
            Err(err) => {
                tracing::debug!(?err, "local_addr() failed for routing-based detection");
            }
        }
    }
    None
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct InterfaceIpv4 {
    name: String,
    addr: std::net::Ipv4Addr,
}

fn collect_ipv4_interfaces() -> anyhow::Result<Vec<InterfaceIpv4>> {
    use if_addrs::get_if_addrs;
    let mut interfaces = Vec::new();
    for iface in get_if_addrs()? {
        if let std::net::IpAddr::V4(ipv4) = iface.addr.ip() {
            interfaces.push(InterfaceIpv4 {
                name: iface.name,
                addr: ipv4,
            });
        }
    }
    Ok(interfaces)
}

fn choose_best_ipv4(interfaces: &[InterfaceIpv4]) -> Option<std::net::Ipv4Addr> {
    interfaces
        .iter()
        .filter(|iface| !iface.addr.is_unspecified())
        .min_by_key(|iface| interface_priority(&iface.name, iface.addr))
        .map(|iface| iface.addr)
}

fn interface_priority(
    name: &str,
    addr: std::net::Ipv4Addr,
) -> (InterfaceCategory, u8, u8, std::net::Ipv4Addr) {
    (
        classify_interface(name, addr),
        u8::from(addr.is_link_local()),
        u8::from(addr.is_private()),
        addr,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum InterfaceCategory {
    Preferred = 0,
    Normal = 1,
    Virtual = 2,
    Loopback = 3,
}

fn classify_interface(name: &str, addr: std::net::Ipv4Addr) -> InterfaceCategory {
    if addr.is_loopback() {
        return InterfaceCategory::Loopback;
    }
    let normalized = normalize_interface_name(name);
    if is_virtual_interface(&normalized) {
        return InterfaceCategory::Virtual;
    }
    if is_preferred_physical_interface(&normalized) {
        return InterfaceCategory::Preferred;
    }
    InterfaceCategory::Normal
}

fn normalize_interface_name(original: &str) -> String {
    let mut normalized = String::with_capacity(original.len());
    for ch in original.chars() {
        if ch.is_ascii_alphanumeric() {
            normalized.push(ch.to_ascii_lowercase());
        }
    }
    normalized
}

fn is_virtual_interface(name: &str) -> bool {
    const VIRTUAL_PREFIXES: &[&str] = &[
        "br",
        "docker",
        "veth",
        "virbr",
        "vmnet",
        "wg",
        "tailscale",
        "zt",
        "zerotier",
        "tap",
        "tun",
        "utun",
        "ham",
        "vpn",
        "lo",
        "lxc",
    ];
    VIRTUAL_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
        || name.contains("virtual")
}

fn is_preferred_physical_interface(name: &str) -> bool {
    const PHYSICAL_PREFIXES: &[&str] = &[
        "en", "eth", "em", "eno", "ens", "enp", "wl", "ww", "wlan", "ethernet", "lan", "wifi",
    ];
    PHYSICAL_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// Generate a random server name for identifying connections
#[instrument]
pub fn get_random_server_name() -> String {
    rand::random_iter::<u8>()
        .filter(u8::is_ascii_alphanumeric)
        .take(20)
        .map(char::from)
        .collect()
}

// ============================================================================
// tcp server and client functions
// ============================================================================

/// Create a TCP listener for control connections.
///
/// Returns a listener bound to the specified port range (or any available port).
///
/// # Errors
///
/// Returns an error if `bind_ip` is not a valid IP address, `config.port_ranges` fails to parse,
/// or binding the TCP listener fails.
#[instrument(skip(config))]
pub async fn create_tcp_control_listener(
    config: &TcpConfig,
    bind_ip: Option<&str>,
) -> anyhow::Result<tokio::net::TcpListener> {
    let bind_addr = if let Some(ip_str) = bind_ip {
        let ip = ip_str
            .parse::<std::net::IpAddr>()
            .with_context(|| format!("invalid IP address: {ip_str}"))?;
        std::net::SocketAddr::new(ip, 0)
    } else {
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0)
    };
    let listener = if let Some(ranges_str) = config.port_ranges.as_deref() {
        let ranges = port_ranges::PortRanges::parse(ranges_str)?;
        ranges.bind_tcp_listener(bind_addr.ip()).await?
    } else {
        tokio::net::TcpListener::bind(bind_addr).await?
    };
    let local_addr = listener.local_addr()?;
    tracing::info!("TCP control listener bound to {}", local_addr);
    Ok(listener)
}

/// Create a TCP listener for data connections (file transfers).
///
/// Returns a listener bound to the specified port range (or any available port).
///
/// # Errors
///
/// Returns an error if `bind_ip` is not a valid IP address, `config.port_ranges` fails to parse,
/// or binding the TCP listener fails.
#[instrument(skip(config))]
pub async fn create_tcp_data_listener(
    config: &TcpConfig,
    bind_ip: Option<&str>,
) -> anyhow::Result<tokio::net::TcpListener> {
    let bind_addr = if let Some(ip_str) = bind_ip {
        let ip = ip_str
            .parse::<std::net::IpAddr>()
            .with_context(|| format!("invalid IP address: {ip_str}"))?;
        std::net::SocketAddr::new(ip, 0)
    } else {
        std::net::SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0)
    };
    let listener = if let Some(ranges_str) = config.port_ranges.as_deref() {
        let ranges = port_ranges::PortRanges::parse(ranges_str)?;
        ranges.bind_tcp_listener(bind_addr.ip()).await?
    } else {
        tokio::net::TcpListener::bind(bind_addr).await?
    };
    let local_addr = listener.local_addr()?;
    tracing::info!("TCP data listener bound to {}", local_addr);
    Ok(listener)
}

/// Get the external address of a TCP listener.
///
/// Similar to `get_endpoint_addr_with_bind_ip`, replaces `0.0.0.0` with the local IP.
///
/// # Errors
///
/// Returns an error if querying the listener's local address fails or resolving a non-wildcard
/// local IP address fails.
pub fn get_tcp_listener_addr(
    listener: &tokio::net::TcpListener,
    bind_ip: Option<&str>,
) -> anyhow::Result<std::net::SocketAddr> {
    let local_addr = listener.local_addr()?;
    if local_addr.ip().is_unspecified() {
        let local_ip = get_local_ip(bind_ip).context("failed to get local IP address")?;
        Ok(std::net::SocketAddr::new(local_ip, local_addr.port()))
    } else {
        Ok(local_addr)
    }
}

/// Return the IP address on the listener's host that SSH port forwards (`-L`/`-R`) should target.
///
/// Wildcard listeners (`0.0.0.0` / `::`) map to their matching loopback address (`127.0.0.1` /
/// `::1`); explicitly bound addresses are preserved as-is.
///
/// # Errors
///
/// Returns an error if querying the listener's local socket address fails.
pub fn get_tcp_listener_tunnel_target_ip(
    listener: &tokio::net::TcpListener,
) -> anyhow::Result<std::net::IpAddr> {
    match listener.local_addr()? {
        std::net::SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
            Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
        }
        std::net::SocketAddr::V4(v4) => Ok(std::net::IpAddr::V4(*v4.ip())),
        std::net::SocketAddr::V6(v6) if v6.ip().is_unspecified() => {
            Ok(std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST))
        }
        std::net::SocketAddr::V6(v6) => Ok(std::net::IpAddr::V6(*v6.ip())),
    }
}

/// Connect to a TCP control server with a caller-selected timeout and the standard socket options.
///
/// # Errors
///
/// Returns an error if connecting to `addr` fails or exceeds `timeout`.
#[instrument(skip(config))]
pub async fn connect_tcp_control_with_timeout(
    addr: std::net::SocketAddr,
    config: &TcpConfig,
    timeout: std::time::Duration,
) -> anyhow::Result<tokio::net::TcpStream> {
    let stream = tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr))
        .await
        .with_context(|| {
            format!(
                "connection to {} timed out after {}",
                addr,
                humantime::format_duration(timeout)
            )
        })?
        .with_context(|| format!("failed to connect to {addr}"))?;
    configure_control_connection(&stream, config.keepalive_sec);
    tracing::debug!("connected to TCP control server at {}", addr);
    Ok(stream)
}

/// Connect to a TCP control server, applying the connect timeout and the standard socket options.
///
/// # Errors
///
/// Returns an error if connecting to `addr` fails or exceeds `config.conn_timeout_sec`.
#[instrument(skip(config))]
pub async fn connect_tcp_control(
    addr: std::net::SocketAddr,
    config: &TcpConfig,
) -> anyhow::Result<tokio::net::TcpStream> {
    connect_tcp_control_with_timeout(
        addr,
        config,
        std::time::Duration::from_secs(config.conn_timeout_sec),
    )
    .await
}

/// Connect a TCP data connection, applying the standard socket options.
///
/// This is the end that receives file data (the destination). Its socket is configured BEFORE it
/// connects, because that is the only moment a receive buffer request takes effect on every
/// kernel: on kernels before 6.11 a request made on an established connection no longer widens
/// the window the socket may advertise. Whether a request is made is decided from the limits of
/// this process's own host and `profile`, and only where it yields more than the kernel's own
/// sizing of the buffer would.
///
/// Deliberately NOT bounded here: the data pool bounds TCP connect + TLS handshake under ONE
/// caller-side deadline, and an inner timeout would double-count it. Takes the profile and
/// keepalive budget rather than a whole [`TcpConfig`] because that is what the pool carries.
///
/// These helpers exist so no connection can be established without its socket options:
/// `scripts/check-tcp-socket-config.sh` forbids raw `TcpStream::connect`/`.accept()` and the
/// creation of sockets to connect later outside this file, and inside it requires every
/// connecting/accepting function to configure what it opened.
///
/// # Errors
///
/// Returns an I/O error if creating the socket or connecting to `addr` fails.
pub async fn connect_tcp_data(
    addr: std::net::SocketAddr,
    profile: NetworkProfile,
    keepalive_sec: u64,
) -> std::io::Result<tokio::net::TcpStream> {
    let receive_buffer = ReceiveBufferRequest::for_this_host(profile);
    connect_tcp_data_requesting(addr, receive_buffer, keepalive_sec).await
}

/// What [`connect_tcp_data`] does once the request is decided. Separate so that a test can hand
/// in a request of its own choosing.
async fn connect_tcp_data_requesting(
    addr: std::net::SocketAddr,
    receive_buffer: ReceiveBufferRequest,
    keepalive_sec: u64,
) -> std::io::Result<tokio::net::TcpStream> {
    // a socket that is not connected yet, so that every option is in place when the connection is
    // made. the call below only takes such a socket: once this one has been turned into a tokio
    // socket, which is what can connect, a receive buffer can no longer be asked for
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::STREAM.nonblocking(),
        Some(socket2::Protocol::TCP),
    )?;
    configure_data_socket_before_connect(&socket, keepalive_sec, receive_buffer);
    let socket = tokio::net::TcpSocket::from_std_stream(socket.into());
    socket.connect(addr).await
}

/// Accept one TCP control connection, applying the standard socket options before returning it.
///
/// The wait is bounded by the CALLER (each control accept awaits one specific peer under its own
/// timeout and error wording); the configuration lives here so no accepted control connection can
/// miss it. Cancel-safe exactly as `TcpListener::accept` is: the accept is the only await, and the
/// configuration runs synchronously in the same poll that completes it.
///
/// # Errors
///
/// Returns an I/O error if accepting a connection from `listener` fails.
pub async fn accept_tcp_control(
    listener: &tokio::net::TcpListener,
    config: &TcpConfig,
) -> std::io::Result<(tokio::net::TcpStream, std::net::SocketAddr)> {
    let (stream, addr) = listener.accept().await?;
    configure_control_connection(&stream, config.keepalive_sec);
    Ok((stream, addr))
}

/// Accept one TCP data connection, applying the standard socket options before returning it.
///
/// This is the end that sends file data (the source). It asks for a send buffer where the limits
/// of this process's own host make that yield more than the kernel's own sizing would for
/// `profile`; a send buffer can be asked for once the connection exists.
///
/// Data connections get no `TCP_USER_TIMEOUT` — a throttled receiver legitimately stops reading
/// mid-file, and aborting that sender would fail a copy that used to just run slow (see
/// [`ConnectionKind`]). Unbounded like [`connect_tcp_data`]: the source's accept loop runs
/// for the life of the pool. Cancel-safe as `TcpListener::accept` is (see
/// [`accept_tcp_control`]), so it can sit in a `select!` arm.
///
/// # Errors
///
/// Returns an I/O error if accepting a connection from `listener` fails.
pub async fn accept_tcp_data(
    listener: &tokio::net::TcpListener,
    profile: NetworkProfile,
    keepalive_sec: u64,
) -> std::io::Result<(tokio::net::TcpStream, std::net::SocketAddr)> {
    let send_buffer = SendBufferRequest::for_this_host(profile);
    accept_tcp_data_requesting(listener, send_buffer, keepalive_sec).await
}

/// What [`accept_tcp_data`] does once the request is decided. Separate so that a test can hand
/// in a request of its own choosing.
async fn accept_tcp_data_requesting(
    listener: &tokio::net::TcpListener,
    send_buffer: SendBufferRequest,
    keepalive_sec: u64,
) -> std::io::Result<(tokio::net::TcpStream, std::net::SocketAddr)> {
    let (stream, addr) = listener.accept().await?;
    configure_accepted_data_connection(&stream, keepalive_sec, send_buffer);
    Ok((stream, addr))
}

/// Number of unacknowledged keepalive probes tolerated before a connection is declared dead.
///
/// Decides the outcome only where `TCP_USER_TIMEOUT` is NOT set — on Linux the user timeout
/// overrides the probe count, so this is inert on [`ConnectionKind::Control`] and is what actually
/// ends a dead [`ConnectionKind::Data`] connection (after idle + retries × interval).
pub const TCP_KEEPALIVE_RETRIES: u32 = 6;

/// What an rcp TCP connection carries, which decides whether `TCP_USER_TIMEOUT` applies.
///
/// The user timeout aborts a connection whose data stays unacknowledged for the budget — and a
/// peer that has simply STOPPED READING is indistinguishable from a dead one at that level. It is
/// therefore only safe on a connection that application backpressure never legitimately blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionKind {
    /// Protocol messages: source↔destination control.
    /// Reads are driven by a dispatch loop that does not block on transfer-sized work.
    Control,
    /// Pooled source→destination bulk file transfer, where the receiver legitimately stops
    /// reading for as long as its throttles make it wait.
    Data,
}

impl std::fmt::Display for ConnectionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control => write!(f, "control"),
            Self::Data => write!(f, "data"),
        }
    }
}

/// Configure a control connection, at either end, once it is established.
///
/// Control connections carry little data and ask the kernel for no buffer size.
fn configure_control_connection(stream: &tokio::net::TcpStream, keepalive_sec: u64) {
    configure_tcp_socket(
        &socket2::SockRef::from(stream),
        keepalive_sec,
        ConnectionKind::Control,
        None,
        None,
    );
}

/// Configure a data connection the source has accepted. This end sends the file data.
///
/// A send buffer can still be asked for on an established connection. A receive buffer cannot,
/// and this function cannot be handed one: see [`configure_data_socket_before_connect`].
fn configure_accepted_data_connection(
    stream: &tokio::net::TcpStream,
    keepalive_sec: u64,
    send_buffer: SendBufferRequest,
) {
    configure_tcp_socket(
        &socket2::SockRef::from(stream),
        keepalive_sec,
        ConnectionKind::Data,
        send_buffer.size(),
        None,
    );
}

/// Configure the socket of a data connection the destination is about to make. This end
/// receives the file data.
///
/// This is the only place a receive buffer is asked for, and the parameter type keeps it so: a
/// `socket2::Socket` is what [`connect_tcp_data`] holds before it connects, and neither the tokio
/// socket it turns into nor the connected stream can be passed here. Asked for on an established
/// connection, a receive buffer no longer widens the window the socket may advertise on kernels
/// before 6.11. The buffer keeps the size asked for, but neither the mark nor the window limit
/// that the request leaves on the socket stays, because either would narrow the connection's
/// window scale (see `unmark_receive_buffer` and `clear_window_limit`).
fn configure_data_socket_before_connect(
    socket: &socket2::Socket,
    keepalive_sec: u64,
    receive_buffer: ReceiveBufferRequest,
) {
    configure_tcp_socket(
        &socket2::SockRef::from(socket),
        keepalive_sec,
        ConnectionKind::Data,
        None,
        receive_buffer.size(),
    );
}

/// Take the kernel's "fixed by a request" mark off a socket's receive buffer, keeping its size.
///
/// A receive buffer that is still marked when the socket connects makes the kernel choose the
/// connection's window scale for half of that buffer and no more. The scale cannot change later,
/// and unless that half is a power of two it leaves the socket unable to advertise the rest of
/// its buffer: 0.25 MiB of the 416 KiB that a stock request limit grants, of which kernels from
/// 6.6 on would otherwise use 0.30. Without the mark the scale is chosen as for any other socket.
/// The size stays, because the kernel only ever grows an unmarked buffer, and a request is made
/// only for more than it grows them to.
///
/// Kernels before 5.15 cannot do this (they do not know `SO_BUF_LOCK`). They never use more than
/// half of a buffer for the window, which the narrower scale covers. From 7.1 the mark is no
/// longer all that a request leaves behind (see `clear_window_limit`).
fn unmark_receive_buffer(socket: &socket2::SockRef<'_>) {
    use std::os::fd::AsRawFd;
    const SO_BUF_LOCK: libc::c_int = 72;
    const RECEIVE_BUFFER_MARK: libc::c_int = 2;
    let mut marks: libc::c_int = 0;
    let mut length = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>())
        .expect("c_int size fits in socklen_t");
    // SAFETY: `socket` is a live descriptor and `marks`/`length` are valid writable pointers of
    // size `size_of::<libc::c_int>()`.
    let get_failed = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            SO_BUF_LOCK,
            (&raw mut marks).cast(),
            &raw mut length,
        )
    } != 0;
    let failed = get_failed || {
        marks &= !RECEIVE_BUFFER_MARK;
        // SAFETY: `socket` is a live descriptor and `marks` holds a valid `c_int` of the `length`
        // bytes written by `getsockopt(SO_BUF_LOCK)`.
        let rc = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                SO_BUF_LOCK,
                (&raw const marks).cast(),
                length,
            )
        };
        rc != 0
    };
    if failed {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENOPROTOOPT) {
            tracing::debug!("this kernel keeps a requested TCP receive buffer marked as fixed");
        } else {
            tracing::warn!("failed to take the fixed mark off the TCP receive buffer: {error:#}");
        }
    }
}

/// Take the limit off the window of a socket that asked for a receive buffer and has not connected
/// yet (`TCP_WINDOW_CLAMP`).
///
/// From kernel 7.1 a request sets this limit at once, to the half of the buffer that the kernel
/// starts out using for the window. When the socket connects, the window scale is chosen for that
/// limit, whether the buffer is still marked or not, which narrows it exactly as the mark did on
/// earlier kernels (see `unmark_receive_buffer`). A socket that has not connected may have the
/// limit set back to none, and the kernel sets it from the buffer again once the connection is
/// established, as it does for every socket: only the scale differs. Before 7.1 a request leaves
/// no limit and this changes nothing.
#[cfg(target_os = "linux")]
fn clear_window_limit(socket: &socket2::SockRef<'_>) {
    use std::os::fd::AsRawFd;
    let none: libc::c_int = 0;
    let length = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>())
        .expect("c_int size fits in socklen_t");
    // safety: the call passes a pointer to a live integer of the stated size
    let failed = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_WINDOW_CLAMP,
            (&raw const none).cast(),
            length,
        ) != 0
    };
    if failed {
        let error = std::io::Error::last_os_error();
        tracing::warn!(
            "failed to take the window limit off a TCP socket that asked for a receive buffer: {error:#}"
        );
    }
}

/// Set the options of an rcp TCP socket: no-delay, buffer sizes, and dead-peer detection.
///
/// This is the ONE place these options are set. They used to be hand-paired per connection
/// (`set_nodelay` at 7 sites, buffer sizing at 4, so two sites got no buffer sizing at all), which
/// is the missed-exit-path smell: a new option has to be copied into every site and eventually is
/// not. `scripts/check-tcp-socket-config.sh` enforces that no other site sets any of these
/// options itself, and that every function opening or accepting a TCP connection configures it.
///
/// Nothing calls this but the three functions above, one for each kind of socket rcp has. Their
/// signatures decide what may be asked of the kernel, and when: a control connection asks for no
/// buffer size, an accepted data connection may ask for a send buffer, and only a data socket
/// that has not connected yet may ask for a receive buffer, because that is the only moment such
/// a request takes effect on every kernel. A buffer nobody asks for is sized by the kernel.
///
/// `keepalive_sec` is the budget for noticing that the peer's HOST has vanished (power loss,
/// severed link, destroyed VM). Such a peer sends neither FIN nor RST, so an await on it never
/// completes — the control reads on source and destination hang forever. Two options cover
/// different halves of that, and `kind` decides which apply:
///
/// - `SO_KEEPALIVE` (`TCP_KEEPIDLE`/`TCP_KEEPINTVL`/`TCP_KEEPCNT`), on EVERY connection, probes an
///   IDLE one — source↔destination control streams and data connections between transfers.
/// - `TCP_USER_TIMEOUT`, on [`ConnectionKind::Control`] ONLY, bounds how long UNACKED data may
///   stay outstanding. Keepalive never fires while data is in flight, so without it the kernel
///   retransmits for roughly 15 minutes (`tcp_retries2`) before giving up.
///
/// **Why data connections do not get the user timeout.** It cannot tell a dead peer from a live
/// one that has stopped reading: with the receiver's window at zero and every zero-window probe
/// ACKed, the sender is still aborted once the budget expires. The destination does exactly that —
/// it awaits its per-file iops reservation after reading a file header and before reading any of
/// its bytes, so `--iops-throttle 50` on a 10 GiB file at 1 MiB chunks leaves that socket unread
/// for minutes. Under a shared budget the copy would FAIL where it used to merely run slow. The
/// price is stated plainly: a host that vanishes MID-TRANSFER is detected only by the kernel's
/// retransmission limit (~15 minutes), exactly as before this option existed — an idle data
/// connection is still caught by keepalive after idle + retries × interval.
///
/// Control bookkeeping does not consume filesystem ops tokens, but the reader can still wait for
/// parent creation, owned directory-job capacity, or inline finalization. The filesystem work
/// behind those waits remains rate- and congestion-limited, so a low `--ops-throttle` or stalled
/// storage can stop reads. Pending sender data can reach the user-timeout budget once the receive
/// buffer fills and closes the window. Removing the per-message rate charge does not make control
/// connections backpressure-free.
///
/// The keepalive sub-values are derived from the single budget rather than exposed individually, so
/// their relationship stays correct by construction: idle at half the budget, probes every twelfth
/// of it, [`TCP_KEEPALIVE_RETRIES`] of them. `keepalive_sec == 0` disables both mechanisms and
/// leaves only no-delay and the buffer requests.
///
/// Every option is best effort: a failure is logged and tolerated, because a socket option that a
/// platform or a container policy refuses is not a reason to fail a copy.
fn configure_tcp_socket(
    sock_ref: &socket2::SockRef<'_>,
    keepalive_sec: u64,
    kind: ConnectionKind,
    send_buffer: Option<usize>,
    receive_buffer: Option<usize>,
) {
    if let Err(err) = sock_ref.set_tcp_nodelay(true) {
        tracing::warn!("failed to set TCP_NODELAY: {err:#}");
    }
    if let Some(size) = send_buffer
        && let Err(err) = sock_ref.set_send_buffer_size(size)
    {
        tracing::warn!("failed to set TCP send buffer size: {err:#}");
    }
    if let Some(size) = receive_buffer {
        match sock_ref.set_recv_buffer_size(size) {
            Ok(()) => {
                unmark_receive_buffer(sock_ref);
                #[cfg(target_os = "linux")]
                clear_window_limit(sock_ref);
            }
            Err(err) => tracing::warn!("failed to set TCP receive buffer size: {err:#}"),
        }
    }
    if let (Ok(send), Ok(recv)) = (sock_ref.send_buffer_size(), sock_ref.recv_buffer_size()) {
        // a buffer nobody asked for is shown at its starting size; the kernel grows it later
        tracing::debug!(
            "TCP socket buffer sizes on {kind} connection: send={}{} recv={}{}",
            bytesize::ByteSize(send as u64),
            if send_buffer.is_some() {
                " (requested)"
            } else {
                ""
            },
            bytesize::ByteSize(recv as u64),
            if receive_buffer.is_some() {
                " (requested)"
            } else {
                ""
            },
        );
    }
    if keepalive_sec == 0 {
        tracing::debug!("TCP keepalive and user timeout disabled on {kind} connection");
        return;
    }
    // clamped to 1s: the kernel rejects a zero idle/interval, which a budget under 12s would
    // otherwise produce
    let idle_sec = std::cmp::max(keepalive_sec / 2, 1);
    let interval_sec = std::cmp::max(keepalive_sec / 12, 1);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(idle_sec))
        .with_interval(std::time::Duration::from_secs(interval_sec))
        .with_retries(TCP_KEEPALIVE_RETRIES);
    // each log reports what LANDED, not what was attempted: `set_tcp_keepalive` turns SO_KEEPALIVE
    // on and then bails on the first sub-option that fails, so a partial failure leaves keepalive
    // enabled at the system defaults (7200s idle) — a line claiming the configured values would be
    // actively misleading about how long a dead peer goes unnoticed
    match sock_ref.set_tcp_keepalive(&keepalive) {
        Ok(()) => tracing::debug!(
            "TCP keepalive on {kind} connection: idle {idle_sec}s, interval {interval_sec}s, retries {TCP_KEEPALIVE_RETRIES}"
        ),
        Err(err) => tracing::warn!(
            "failed to configure TCP keepalive on {kind} connection (it may be enabled at system defaults): {err:#}"
        ),
    }
    // tcp_user_timeout is Linux-only; elsewhere keepalive alone covers the idle case
    #[cfg(target_os = "linux")]
    if kind == ConnectionKind::Control {
        let user_timeout = std::time::Duration::from_secs(keepalive_sec);
        match sock_ref.set_tcp_user_timeout(Some(user_timeout)) {
            Ok(()) => {
                tracing::debug!("TCP_USER_TIMEOUT on control connection: {keepalive_sec}s");
            }
            Err(err) => tracing::warn!("failed to set TCP_USER_TIMEOUT: {err:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{Condvar, Mutex};

    fn nonzero(value: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(value).unwrap()
    }

    fn test_protocol_version(semantic: &str) -> version::ProtocolVersion {
        version::ProtocolVersion {
            semantic: semantic.into(),
            git_describe: None,
            git_hash: None,
        }
    }

    #[test]
    fn version_mismatch_same_release_recommends_matching_build() {
        let local = test_protocol_version("0.42.0+w11");
        for semantic in ["0.42.0+w10", "0.42.0"] {
            let remote = test_protocol_version(semantic);
            let error = rcpd_version_mismatch_error(&local, &remote, "example").to_string();
            assert!(error.contains("Local:  rcp 0.42.0+w11"));
            assert!(error.contains(&format!("Remote: rcpd {semantic} on host 'example'")));
            assert!(error.contains("matching build"));
            assert!(error.contains("--auto-deploy-rcpd"));
            assert!(!error.contains("cargo install"));
        }
    }

    #[test]
    fn version_mismatch_different_release_shows_conditional_registry_command() {
        let local = test_protocol_version("0.42.0+w11");
        let remote = test_protocol_version("0.41.0+w10");
        let error = rcpd_version_mismatch_error(&local, &remote, "user@host").to_string();
        assert!(error.contains("Remote: rcpd 0.41.0+w10 on host 'user@host'"));
        assert!(error.contains("If the local rcp was installed from crates.io"));
        assert!(error.lines().any(|line| line
            == "RUSTFLAGS='--cfg tokio_unstable' cargo install --locked rcp-tools-rcp --version '0.42.0'"));
        assert!(error.contains("--protocol-version"));
    }

    mod localhost_ssh_tests {
        use super::*;

        fn test_rcpd_config() -> protocol::RcpdConfig {
            protocol::RcpdConfig {
                verbose: 0,
                fail_early: false,
                preview_only: false,
                max_workers: 0,
                max_blocking_threads: 0,
                files_in_flight: protocol::RcpdFilesInFlight::Explicit(
                    common::ConcurrencyLimit::Limited(nonzero(4)),
                ),
                ops_throttle: 0,
                iops_throttle: 0,
                chunk_size: 0,
                auto_meta: None,
                auto_meta_histogram: false,
                auto_meta_histogram_log: None,
                auto_meta_histogram_interval: std::time::Duration::from_secs(1),
                no_cache: common::copy_data::NoCache::default(),
                sparse: common::copy_data::SparsePolicy::default(),
                dereference: false,
                require_toctou_safe: false,
                overwrite: false,
                overwrite_compare: "size,mtime".to_string(),
                overwrite_manifest_max_entries: protocol::DEFAULT_OVERWRITE_MANIFEST_MAX_ENTRIES,
                overwrite_filter: None,
                ignore_existing: false,
                delete: false,
                delete_excluded: false,
                skip_specials: false,
                debug_log_prefix: None,
                port_ranges: None,
                progress: false,
                progress_delay: None,
                remote_copy_conn_timeout_sec: DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT.as_secs(),
                remote_keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                network_profile: NetworkProfile::default(),
                buffer_size: None,
                buffer_retention_limit: None,
                bandwidth_limit: None,
                max_connections: 4,
                pending_writes_multiplier: 1,
                chrome_trace_prefix: None,
                timings_prefix: None,
                timings_detail: false,
                flamegraph_prefix: None,
                profile_level: None,
                tokio_console: false,
                tokio_console_port: None,
                dial9: None,
                encryption: false,
                ssh_tunnels: 0,
            }
        }

        async fn prepare_test_rcpd(
            session: &SshSession,
            explicit_rcpd_path: Option<&str>,
            auto_deploy_rcpd: bool,
            cleanup: &RemoteCleanup,
        ) -> anyhow::Result<PreparedRcpd> {
            prepare_rcpd_with_context(
                session,
                explicit_rcpd_path,
                auto_deploy_rcpd,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
                None,
            )
            .await
        }

        #[cfg(target_os = "linux")]
        struct KillTestProcessOnDrop {
            pid: String,
            process: std::path::PathBuf,
            start_time: String,
        }

        #[cfg(target_os = "linux")]
        impl KillTestProcessOnDrop {
            fn new(pid: String) -> Self {
                let process = std::path::PathBuf::from(format!("/proc/{pid}"));
                let start_time = linux_process_start_time(&process)
                    .expect("failed-rcpd test process must expose a stable identity");
                Self {
                    pid,
                    process,
                    start_time,
                }
            }
        }

        #[cfg(target_os = "linux")]
        impl Drop for KillTestProcessOnDrop {
            fn drop(&mut self) {
                if linux_process_start_time(&self.process).as_ref() == Some(&self.start_time) {
                    let _ = std::process::Command::new("kill")
                        .args(["-KILL", self.pid.as_str()])
                        .status();
                }
            }
        }

        #[cfg(target_os = "linux")]
        async fn spawn_failed_rcpd_that_never_exits(
            session: &ManagedSshSession,
            directory: &std::path::Path,
        ) -> (
            RcpdChild,
            tokio::io::BufReader<streams::BoxedRead>,
            KillTestProcessOnDrop,
        ) {
            use std::os::unix::fs::PermissionsExt;
            use tokio::io::AsyncBufReadExt;

            let script = directory.join("failed-rcpd");
            let process_pid = directory.join("process-pid");
            std::fs::write(
            &script,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$$\" > {}\nprintf '%s\\n' 'not a readiness record' >&2\nexec sleep 30\n",
                shell_escape(process_pid.to_str().unwrap()),
            ),
        )
        .unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let mut command =
                openssh::Session::to_command(session.clone(), script.to_str().unwrap());
            command
                .stdin(openssh::Stdio::piped())
                .stdout(openssh::Stdio::piped())
                .stderr(openssh::Stdio::piped());
            let mut child = RcpdChild::Mux(command.spawn().await.unwrap());
            let stderr = child.take_stderr().unwrap();
            let mut stderr_reader = tokio::io::BufReader::new(stderr);
            let mut readiness = String::new();
            stderr_reader.read_line(&mut readiness).await.unwrap();
            assert_eq!(readiness, "not a readiness record\n");
            let pid = std::fs::read_to_string(process_pid).unwrap();
            let guard = KillTestProcessOnDrop::new(pid.trim().to_string());
            (child, stderr_reader, guard)
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_failed_rcpd_reap_timeout_releases_child_session() {
            let directory = tempfile::tempdir().unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let preparation = PreparationContext::uncancelled(cleanup.clone());
            let session = setup_ssh_session(
                &SshSession::local(),
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
            )
            .await
            .expect("localhost SSH must be available");
            let weak_session = std::sync::Arc::downgrade(&session.0);
            let (child, stderr_reader, _process) =
                spawn_failed_rcpd_that_never_exits(&session, directory.path()).await;

            let diagnostic = reap_failed_rcpd(child, "localhost", Some(stderr_reader)).await;
            assert!(diagnostic.is_none());
            drop(session);
            drop(preparation);

            assert!(
                weak_session.upgrade().is_none(),
                "an expired failed-rcpd reap must release its child and managed SSH session"
            );
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_cancelled_failed_rcpd_reap_releases_child_session() {
            let directory = tempfile::tempdir().unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let preparation = PreparationContext::uncancelled(cleanup.clone());
            let session = setup_ssh_session(
                &SshSession::local(),
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
            )
            .await
            .expect("localhost SSH must be available");
            let weak_session = std::sync::Arc::downgrade(&session.0);
            let (child, stderr_reader, _process) =
                spawn_failed_rcpd_that_never_exits(&session, directory.path()).await;
            let (first_poll_tx, first_poll_rx) = tokio::sync::oneshot::channel();
            let reaper = tokio::spawn(async move {
                let mut reaper =
                    Box::pin(reap_failed_rcpd(child, "localhost", Some(stderr_reader)));
                let mut first_poll_tx = Some(first_poll_tx);
                std::future::poll_fn(move |context| {
                    let result = std::future::Future::poll(reaper.as_mut(), context);
                    if let Some(first_poll_tx) = first_poll_tx.take() {
                        let _ = first_poll_tx.send(());
                    }
                    result
                })
                .await
            });
            first_poll_rx.await.unwrap();

            reaper.abort();
            let error = reaper.await.unwrap_err();
            assert!(error.is_cancelled());
            drop(session);
            drop(preparation);

            assert!(
                weak_session.upgrade().is_none(),
                "cancelling a failed-rcpd reap must release its child and managed SSH session"
            );
            cleanup.finish();
        }

        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_command_output_uses_required_bootstrap_deadline() {
            let cleanup = RemoteCleanup::new().unwrap();
            let preparation = PreparationContext::uncancelled(cleanup.clone());
            let session = setup_ssh_session(
                &SshSession::local(),
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
            )
            .await
            .expect("localhost SSH must be available");
            let mut command = openssh::Session::to_command(session, "sh");
            command.arg("-c").arg("sleep 30");
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                preparation.remote_output(
                    command,
                    "remote discovery probe",
                    BootstrapDeadline::new(std::time::Duration::from_millis(100)),
                ),
            )
            .await
            .expect("the shared remote-command helper did not enforce its deadline");
            let error = result.expect_err("the hanging remote command unexpectedly completed");
            assert!(
                format!("{error:#}").contains("remote discovery probe timed out after 100ms"),
                "configured deadline missing from remote-command error: {error:#}"
            );
            drop(preparation);
            cleanup.finish();
        }

        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_home_lookup_uses_required_bootstrap_deadline() {
            let cleanup = RemoteCleanup::new().unwrap();
            let preparation = PreparationContext::uncancelled(cleanup.clone());
            let session = setup_ssh_session(
                &SshSession::local(),
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
            )
            .await
            .expect("localhost SSH must be available");
            let mut command = openssh::Session::to_command(session, "sh");
            command.arg("-c").arg("sleep 30");
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                run_remote_home_probe(
                    command,
                    &preparation,
                    BootstrapDeadline::new(std::time::Duration::from_millis(100)),
                ),
            )
            .await
            .expect("the HOME lookup ignored its configured deadline");
            let error = result.expect_err("the hanging HOME lookup unexpectedly completed");
            assert!(
                format!("{error:#}").contains("remote HOME lookup timed out after 100ms"),
                "configured deadline missing from HOME lookup error: {error:#}"
            );
            drop(preparation);
            cleanup.finish();
        }

        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_cancelled_command_output_is_bounded() {
            let cancellation = tokio_util::sync::CancellationToken::new();
            let cleanup = RemoteCleanup::new().unwrap();
            let preparation = PreparationContext::new(cancellation.clone(), cleanup.clone());
            let session = setup_ssh_session(
                &SshSession::local(),
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::Off,
            )
            .await
            .expect("localhost SSH must be available");
            let mut command = openssh::Session::to_command(session, "sh");
            command.arg("-c").arg("sleep 30");
            let cancel = tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                cancellation.cancel();
            });

            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                preparation.remote_output(
                    command,
                    "remote cancellation probe",
                    BootstrapDeadline::new(std::time::Duration::from_secs(30)),
                ),
            )
            .await
            .expect("peer cancellation did not bound the remote command");
            cancel.await.unwrap();
            drop(preparation);
            cleanup.finish();
            let error = result.expect_err("the cancelled remote command unexpectedly completed");
            assert!(
                format!("{error:#}")
                    .contains("rcpd preparation cancelled because peer preparation failed"),
                "peer cancellation missing from remote-command error: {error:#}"
            );
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_start_rcpd_uses_configured_version_probe_timeout() {
            use std::os::unix::fs::PermissionsExt;

            let directory = std::env::temp_dir().join(format!(
                "rcp-configured-probe-timeout-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            ));
            std::fs::create_dir(&directory).unwrap();
            let script = directory.join("rcpd");
            std::fs::write(
            &script,
            "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  exec sleep 30\nfi\nexit 99\n",
        )
        .unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cleanup = RemoteCleanup::new().unwrap();

            let mut config = test_rcpd_config();
            config.remote_copy_conn_timeout_sec = 1;
            let result = tokio::time::timeout(std::time::Duration::from_secs(8), async {
                prepare_rcpd_with_context(
                    &SshSession::local(),
                    Some(script.to_str().unwrap()),
                    false,
                    PreparationContext::uncancelled(cleanup.clone()),
                    std::time::Duration::from_secs(config.remote_copy_conn_timeout_sec),
                    config.remote_keepalive_sec,
                    AgentForwardMode::Off,
                    None,
                )
                .await?
                .spawn(&config, None, protocol::RcpdRole::Source)
                .await
            })
            .await
            .expect("the configured one-second probe deadline was not honored");
            let Err(error) = result else {
                panic!("the hanging version probe unexpectedly succeeded");
            };
            let error = format!("{error:#}");
            assert!(
                error.contains("timed out after 1s"),
                "configured deadline missing from probe error: {error}"
            );

            cleanup.finish();
            std::fs::remove_dir_all(directory).unwrap();
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_prepared_rcpd_readiness_uses_configured_timeout() {
            use std::os::unix::fs::PermissionsExt;

            let directory = tempfile::tempdir().unwrap();
            let script = directory.path().join("rcpd");
            let daemon_exit = directory.path().join("daemon-exit");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\ncat >/dev/null\nprintf 'exited\\n' > {}\n",
                shell_escape(&version),
                shell_escape(daemon_exit.to_str().unwrap()),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_test_rcpd(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                &cleanup,
            )
            .await
            .unwrap();
            let mut config = test_rcpd_config();
            config.remote_copy_conn_timeout_sec = 1;
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                prepared.spawn(&config, None, protocol::RcpdRole::Source),
            )
            .await
            .expect("the configured one-second readiness deadline was not honored");
            let error = match result {
                Ok(_) => panic!("rcpd without a readiness record unexpectedly started"),
                Err(error) => format!("{error:#}"),
            };
            assert!(
                error.contains("timed out after 1s"),
                "configured deadline missing from readiness error: {error}"
            );
            assert_eq!(std::fs::read_to_string(daemon_exit).unwrap(), "exited\n");
            drop(prepared);
            cleanup.finish();
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_prepared_rcpd_rejects_an_oversized_readiness_record() {
            use std::os::unix::fs::PermissionsExt;

            let directory = tempfile::tempdir().unwrap();
            let script = directory.path().join("rcpd");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\ndd if=/dev/zero bs=71680 count=1 2>/dev/null | tr '\\000' x >&2\ncat >/dev/null\n",
                shell_escape(&version),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_test_rcpd(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                &cleanup,
            )
            .await
            .unwrap();
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                prepared.spawn(&test_rcpd_config(), None, protocol::RcpdRole::Source),
            )
            .await
            .expect("an oversized readiness record must fail before the connection deadline");
            let error = match result {
                Ok(_) => panic!("an oversized readiness record unexpectedly started rcpd"),
                Err(error) => format!("{error:#}"),
            };
            assert!(
                error.contains("readiness record exceeds"),
                "oversized readiness error omitted the size limit: {error}"
            );
            drop(prepared);
            cleanup.finish();
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_prepared_rcpd_spawns_both_roles_after_one_preparation() {
            use std::os::unix::fs::PermissionsExt;

            let directory = std::env::temp_dir().join(format!(
                "rcp-prepared-rcpd-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            ));
            std::fs::create_dir(&directory).unwrap();
            let script = directory.join("rcpd");
            let marker = directory.join("version-probes");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf 'probe\\n' >> {}\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\ncat >/dev/null\n",
                shell_escape(marker.to_str().unwrap()),
                shell_escape(&version),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let config = test_rcpd_config();
            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_test_rcpd(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                &cleanup,
            )
            .await
            .unwrap();
            let source = prepared
                .spawn(&config, None, protocol::RcpdRole::Source)
                .await
                .unwrap();
            let destination = prepared
                .spawn(&config, None, protocol::RcpdRole::Destination)
                .await
                .unwrap();
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "probe\n");
            wait_for_rcpd_process(source).await.unwrap();
            wait_for_rcpd_process(destination).await.unwrap();
            drop(prepared);
            cleanup.finish();
            std::fs::remove_dir_all(directory).unwrap();
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_wait_for_rcpd_process_retains_daemon_diagnostics() {
            use std::os::unix::fs::PermissionsExt;

            let directory = std::env::temp_dir().join(format!(
                "rcp-rcpd-diagnostics-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            ));
            std::fs::create_dir(&directory).unwrap();
            let script = directory.join("rcpd");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\nprintf '%s\\n' 'daemon stderr detail' >&2\nexit 42\n",
                shell_escape(&version),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_test_rcpd(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                &cleanup,
            )
            .await
            .unwrap();
            let process = prepared
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Source)
                .await
                .unwrap();
            let error = wait_for_rcpd_process(process).await.unwrap_err();
            let error = format!("{error:#}");
            assert!(
                error.contains("daemon stderr detail"),
                "stderr diagnostic missing: {error}"
            );
            drop(prepared);
            cleanup.finish();
            std::fs::remove_dir_all(directory).unwrap();
        }

        #[cfg(unix)]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_failed_rcpd_bootstrap_reaps_child_before_returning() {
            use std::os::unix::fs::PermissionsExt;

            let directory = std::env::temp_dir().join(format!(
                "rcp-failed-bootstrap-{}-{:016x}",
                std::process::id(),
                rand::random::<u64>()
            ));
            std::fs::create_dir(&directory).unwrap();
            let script = directory.join("rcpd");
            let source_exit = directory.join("source-exit");
            let destination_exit = directory.join("destination-exit");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nif [ \"$2\" = source ]; then\n  printf '%s\\n' 'RCP_ERROR pending file capacity test refusal' >&2\n  marker={}\nelse\n  printf '%s\\n' 'not a readiness record' >&2\n  printf '%s\\n' 'destination listener bind failed'\n  marker={}\nfi\ncat >/dev/null\nprintf 'exited\\n' > \"$marker\"\n",
                shell_escape(&version),
                shell_escape(source_exit.to_str().unwrap()),
                shell_escape(destination_exit.to_str().unwrap()),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_test_rcpd(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                &cleanup,
            )
            .await
            .unwrap();
            let config = test_rcpd_config();

            let Err(refusal) = prepared
                .spawn(&config, None, protocol::RcpdRole::Source)
                .await
            else {
                panic!("startup refusal unexpectedly produced an rcpd process");
            };
            assert!(refusal.to_string().contains("rcpd refused startup"));
            assert!(refusal.chain().any(|cause| {
                cause
                    .to_string()
                    .contains("pending file capacity test refusal")
            }));
            assert_eq!(std::fs::read_to_string(&source_exit).unwrap(), "exited\n");

            let Err(malformed) = prepared
                .spawn(&config, None, protocol::RcpdRole::Destination)
                .await
            else {
                panic!("malformed readiness unexpectedly produced an rcpd process");
            };
            assert!(
                format!("{malformed:#}").contains("unexpected output from rcpd"),
                "unexpected startup error: {malformed:#}"
            );
            assert!(
                format!("{malformed:#}").contains("destination listener bind failed"),
                "startup output must retain the daemon's failure: {malformed:#}"
            );
            assert_eq!(
                std::fs::read_to_string(&destination_exit).unwrap(),
                "exited\n"
            );
            drop(prepared);
            cleanup.finish();
            std::fs::remove_dir_all(directory).unwrap();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_prepared_rcpd_spawns_and_reaps_via_ssh_process() {
            use std::os::unix::fs::PermissionsExt;
            let directory = tempfile::tempdir().unwrap();
            let script = directory.path().join("rcpd");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            let contents = format!(
                "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\ncat >/dev/null\n",
                shell_escape(&version),
            );
            std::fs::write(&script, contents).unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let prepared = prepare_rcpd_with_context(
                &SshSession::local(),
                Some(script.to_str().unwrap()),
                false,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::ForceOn,
                None,
            )
            .await
            .unwrap();
            let process = prepared
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Destination)
                .await
                .unwrap();
            assert!(matches!(process.child, RcpdChild::SshProcess { .. }));
            wait_for_rcpd_process(process).await.unwrap();
            drop(prepared);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        async fn assert_listener_closed_within(
            addr: std::net::SocketAddr,
            tcp_config: &TcpConfig,
            probe_timeout: std::time::Duration,
            grace: std::time::Duration,
            message: &str,
        ) {
            let deadline = tokio::time::Instant::now() + grace;
            loop {
                if connect_tcp_control_with_timeout(addr, tcp_config, probe_timeout)
                    .await
                    .is_err()
                {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline, "{message}");
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }

        #[cfg(target_os = "linux")]
        async fn assert_forwarded_payload(
            addr: std::net::SocketAddr,
            listener: &tokio::net::TcpListener,
            tcp_config: &TcpConfig,
            payload: &'static [u8],
        ) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let tcp_config_owned = tcp_config.clone();
            let send_task = tokio::spawn(async move {
                let mut stream = connect_tcp_control(addr, &tcp_config_owned).await.unwrap();
                stream.write_all(payload).await.unwrap();
                stream.shutdown().await.unwrap();
            });
            let (mut accepted, _) = accept_tcp_control(listener, tcp_config).await.unwrap();
            let mut received = Vec::new();
            accepted.read_to_end(&mut received).await.unwrap();
            send_task.await.unwrap();
            assert_eq!(received, payload);
        }

        #[cfg(target_os = "linux")]
        async fn assert_tunnel_listeners_closed(
            direction: ssh_tunnel::ForwardDirection,
            control_addr: std::net::SocketAddr,
            data_addrs: &[std::net::SocketAddr],
            tcp_config: &TcpConfig,
        ) {
            // verify primary control and data forwards actually close while the retained SSH
            // multiplex master is still running (especially dynamic `-R` using port 0): local
            // `-L` listeners close synchronously before MUX_S_OK, while remote `-R`
            // cancel-tcpip-forward is sent with want_reply=0 so sshd closes its listener
            // asynchronously shortly after MUX_S_OK
            let probe_timeout = std::time::Duration::from_secs(1);
            let async_close_grace = std::time::Duration::from_secs(3);
            for (label, addr) in [
                ("control forward", control_addr),
                ("primary data forward", data_addrs[0]),
            ] {
                match direction {
                    ssh_tunnel::ForwardDirection::Local => {
                        assert!(
                            connect_tcp_control_with_timeout(addr, tcp_config, probe_timeout)
                                .await
                                .is_err(),
                            "{direction:?} {label} {addr} must close immediately while primary master stays alive"
                        );
                    }
                    ssh_tunnel::ForwardDirection::Remote => {
                        assert_listener_closed_within(
                            addr,
                            tcp_config,
                            probe_timeout,
                            async_close_grace,
                            &format!(
                                "{direction:?} {label} {addr} must close while primary master stays alive"
                            ),
                        )
                        .await;
                    }
                }
            }
            // extra owned tunnel sessions are terminated asynchronously by SIGKILL in Drop;
            // confirm their listeners close promptly too
            for &data_addr in &data_addrs[1..] {
                assert_listener_closed_within(
                    data_addr,
                    tcp_config,
                    probe_timeout,
                    async_close_grace,
                    &format!(
                        "{direction:?} extra data forward {data_addr} remained open after close"
                    ),
                )
                .await;
            }
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_ssh_tunnel_set_forwards_traffic_local_and_remote_modes() {
            let cleanup = RemoteCleanup::new().unwrap();
            let tcp_config = TcpConfig::default();
            let control_listener = create_tcp_control_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let data_listener = create_tcp_data_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let target_control = control_listener.local_addr().unwrap();
            let target_data = data_listener.local_addr().unwrap();
            let session = SshSession::local();
            let preparation = PreparationContext::uncancelled(cleanup.clone());
            let primary = setup_ssh_session(
                &session,
                &preparation,
                BootstrapDeadline::new(std::time::Duration::from_secs(10)),
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap();
            let (peer_identity, node_endpoint) =
                probe_peer_identity_and_endpoint(&primary, std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
            for direction in [
                ssh_tunnel::ForwardDirection::Local,
                ssh_tunnel::ForwardDirection::Remote,
            ] {
                let tunnels = ssh_tunnel::SshTunnelSet::open_on_existing_session(
                    direction,
                    &primary,
                    &session,
                    target_control,
                    Some(target_data),
                    2,
                    ssh_tunnel::SshAddressFamily::Any,
                    Some(&peer_identity),
                    node_endpoint,
                    15,
                    std::time::Duration::from_secs(10),
                    &cleanup,
                    &[],
                )
                .await
                .unwrap();
                assert_eq!(tunnels.data_addrs().len(), 2);
                let control_addr = tunnels.control_addr();
                let data_addrs = tunnels.data_addrs().to_vec();
                // verify bytes traverse the control forward and both parallel data forwards
                assert_forwarded_payload(
                    control_addr,
                    &control_listener,
                    &tcp_config,
                    b"ping-ssh-tunnel",
                )
                .await;
                for &data_addr in &data_addrs {
                    assert_forwarded_payload(data_addr, &data_listener, &tcp_config, b"data-lane")
                        .await;
                }
                tunnels.close().await;
                assert_tunnel_listeners_closed(direction, control_addr, &data_addrs, &tcp_config)
                    .await;
            }
            drop(primary);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        fn find_program_in_path(name: &str, fallbacks: &[&str]) -> std::path::PathBuf {
            if let Ok(path_var) = std::env::var("PATH") {
                for dir in std::env::split_paths(&path_var) {
                    let candidate = dir.join(name);
                    if candidate.is_file() {
                        return candidate;
                    }
                }
            }
            for fallback in fallbacks {
                let candidate = std::path::PathBuf::from(fallback);
                if candidate.is_file() {
                    return candidate;
                }
            }
            panic!("{name} binary not found in PATH or fallbacks {fallbacks:?}");
        }

        #[cfg(target_os = "linux")]
        fn find_sshd_program() -> std::path::PathBuf {
            find_program_in_path("sshd", &["/usr/sbin/sshd", "/sbin/sshd"])
        }

        #[cfg(target_os = "linux")]
        fn find_ssh_program() -> std::path::PathBuf {
            find_program_in_path("ssh", &["/usr/bin/ssh"])
        }

        #[cfg(target_os = "linux")]
        struct PrivateSshd {
            _dir: tempfile::TempDir,
            child: std::process::Child,
            addr: std::net::SocketAddr,
            client_key: std::path::PathBuf,
            host_pub_key: String,
        }

        #[cfg(target_os = "linux")]
        fn write_fake_hostname_force_command(dir: &std::path::Path, name: &str) -> String {
            use std::os::unix::fs::PermissionsExt;
            let bin_dir = dir.join("fake-bin");
            std::fs::create_dir_all(&bin_dir).unwrap();
            let uname = bin_dir.join("uname");
            std::fs::write(
                &uname,
                format!("#!/bin/sh\nprintf '%s\\n' {}\n", shell_escape(name)),
            )
            .unwrap();
            std::fs::set_permissions(&uname, std::fs::Permissions::from_mode(0o755)).unwrap();
            let wrapper = dir.join("force-cmd.sh");
            std::fs::write(
                &wrapper,
                format!(
                    "#!/bin/sh\nexport PATH={}:\"$PATH\"\nexec /bin/sh -c \"$SSH_ORIGINAL_COMMAND\"\n",
                    shell_escape(bin_dir.to_str().unwrap()),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
            format!("ForceCommand {}\n", wrapper.display())
        }

        #[cfg(target_os = "linux")]
        impl PrivateSshd {
            fn start(bind_ip: std::net::IpAddr) -> Self {
                Self::start_with_options(bind_ip, None, None)
            }

            fn start_with_options(
                bind_ip: std::net::IpAddr,
                fake_hostname: Option<&str>,
                force_command: Option<&str>,
            ) -> Self {
                use std::os::unix::fs::PermissionsExt;
                let dir = tempfile::tempdir().unwrap();
                let host_key = dir.path().join("host_key");
                let client_key = dir.path().join("client_key");
                let auth_keys = dir.path().join("authorized_keys");
                let sshd_config = dir.path().join("sshd_config");
                let pid_file = dir.path().join("sshd.pid");
                for key in [&host_key, &client_key] {
                    let status = std::process::Command::new("ssh-keygen")
                        .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                        .arg(key)
                        .status()
                        .expect("failed to run ssh-keygen");
                    assert!(status.success(), "ssh-keygen failed for {}", key.display());
                }
                let client_pub = std::fs::read_to_string(client_key.with_extension("pub")).unwrap();
                std::fs::write(&auth_keys, client_pub).unwrap();
                std::fs::set_permissions(&auth_keys, std::fs::Permissions::from_mode(0o600))
                    .unwrap();
                let host_pub_key = std::fs::read_to_string(host_key.with_extension("pub"))
                    .unwrap()
                    .trim()
                    .to_owned();
                let probe = std::net::TcpListener::bind((bind_ip, 0)).unwrap();
                let port = probe.local_addr().unwrap().port();
                drop(probe);
                let listen_spec = match bind_ip {
                    std::net::IpAddr::V4(v4) => format!("{v4}:{port}"),
                    std::net::IpAddr::V6(v6) => format!("[{v6}]:{port}"),
                };
                let force_command_line = if let Some(cmd) = force_command {
                    format!("ForceCommand {cmd}\n")
                } else if let Some(name) = fake_hostname {
                    write_fake_hostname_force_command(dir.path(), name)
                } else {
                    String::new()
                };
                std::fs::write(
                    &sshd_config,
                    format!(
                        "ListenAddress {listen_spec}\n\
                         HostKey {}\n\
                         AuthorizedKeysFile {}\n\
                         PidFile {}\n\
                         StrictModes no\n\
                         PermitRootLogin prohibit-password\n\
                         PasswordAuthentication no\n\
                         KbdInteractiveAuthentication no\n\
                         PubkeyAuthentication yes\n\
                         UsePAM no\n\
                         AllowTcpForwarding yes\n\
                         AllowAgentForwarding yes\n\
                         GatewayPorts no\n\
                         {force_command_line}\
                         Subsystem sftp internal-sftp\n",
                        host_key.display(),
                        auth_keys.display(),
                        pid_file.display(),
                    ),
                )
                .unwrap();
                let sshd = find_sshd_program();
                let mut child = std::process::Command::new(&sshd)
                    .args(["-D", "-e", "-f"])
                    .arg(&sshd_config)
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                    .unwrap_or_else(|e| panic!("failed to start {}: {e:#}", sshd.display()));
                let addr = std::net::SocketAddr::new(bind_ip, port);
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                loop {
                    if std::net::TcpStream::connect_timeout(
                        &addr,
                        std::time::Duration::from_millis(100),
                    )
                    .is_ok()
                    {
                        break;
                    }
                    if let Some(status) = child.try_wait().unwrap() {
                        panic!("private sshd exited prematurely with {status}");
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "timed out waiting for private sshd on {addr}"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Self {
                    _dir: dir,
                    child,
                    addr,
                    client_key,
                    host_pub_key,
                }
            }

            fn is_alive(&mut self) -> bool {
                self.child.try_wait().unwrap().is_none()
                    && std::net::TcpStream::connect_timeout(
                        &self.addr,
                        std::time::Duration::from_millis(250),
                    )
                    .is_ok()
            }
        }

        #[cfg(target_os = "linux")]
        impl Drop for PrivateSshd {
            fn drop(&mut self) {
                let _ = self.child.kill();
                let _ = self.child.wait();
            }
        }

        #[cfg(target_os = "linux")]
        async fn rebind_tcp_listener(addr: std::net::SocketAddr) -> std::net::TcpListener {
            loop {
                match std::net::TcpListener::bind(addr) {
                    Ok(listener) => return listener,
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    Err(error) => panic!("cannot rebind {addr}: {error:#}"),
                }
            }
        }

        #[cfg(target_os = "linux")]
        async fn start_private_sshd_primary(
            timeout: std::time::Duration,
        ) -> (
            tempfile::TempDir,
            PrivateSshd,
            RemoteCleanup,
            ManagedSshSession,
        ) {
            let directory = tempfile::tempdir().unwrap();
            let sshd = PrivateSshd::start(std::net::Ipv4Addr::LOCALHOST.into());
            let known_hosts = directory.path().join("known_hosts");
            std::fs::write(
                &known_hosts,
                format!("[127.0.0.1]:{} {}\n", sshd.addr.port(), sshd.host_pub_key),
            )
            .unwrap();
            write_ssh_config_wrapper(
                directory.path(),
                &format!(
                    "Host localhost\n HostName 127.0.0.1\n Port {}\n IdentitiesOnly yes\n IdentityFile {}\n StrictHostKeyChecking yes\n UserKnownHostsFile {}\n",
                    sshd.addr.port(),
                    sshd.client_key.display(),
                    known_hosts.display(),
                ),
            );
            let cleanup = RemoteCleanup::new().unwrap();
            let primary = setup_ssh_session_with_program(
                &SshSession::local(),
                &PreparationContext::uncancelled(cleanup.clone()),
                &directory.path().join("bin/ssh"),
                BootstrapDeadline::new(timeout),
                SshConnectOptions::default(),
            )
            .await
            .unwrap();
            (directory, sshd, cleanup, primary)
        }

        #[cfg(target_os = "linux")]
        async fn check_cancelled_primary_forwards(
            direction: ssh_tunnel::ForwardDirection,
            acknowledge_rollback: bool,
        ) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let timeout = std::time::Duration::from_secs(5);
            let (_directory, _sshd, cleanup, primary) = start_private_sshd_primary(timeout).await;
            let session = SshSession::local();
            let control_path = primary.control_path();
            let real_path = control_path.with_extension("real");
            std::fs::rename(&control_path, &real_path).unwrap();
            let proxy = tokio::net::UnixListener::bind(&control_path).unwrap();
            let control = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let data = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                .await
                .unwrap();
            let open = || {
                ssh_tunnel::SshTunnelSet::open_on_existing_session(
                    direction,
                    &primary,
                    &session,
                    control.local_addr().unwrap(),
                    Some(data.local_addr().unwrap()),
                    1,
                    ssh_tunnel::SshAddressFamily::Inet,
                    None,
                    None,
                    0,
                    timeout,
                    &cleanup,
                    &[],
                )
            };
            // the master has opened both listeners. Withhold the data acknowledgement from the
            // fallback future, then drop that future exactly as a terminal daemon result does.
            let held = ssh_tunnel::tests::hold_data_forward_reply(proxy, &control_path, &real_path);
            let mut opening = Box::pin(open());
            let (listeners, release) = tokio::select! {
                result = &mut opening => panic!("setup returned before the data acknowledgement: {result:?}"),
                held = held => held,
            };
            for addr in listeners {
                assert_eq!(
                    std::net::TcpListener::bind(addr).unwrap_err().kind(),
                    std::io::ErrorKind::AddrInUse
                );
            }
            drop(opening);
            // retry immediately, while the original mux still withholds its acknowledgements.
            // Hold both old ports so the retry must allocate new listeners.
            let mut retry = Box::pin(open());
            let _rebound = tokio::select! {
                result = &mut retry => panic!("retry returned before rollback settled: {result:?}"),
                ports = async {
                    tokio::join!(rebind_tcp_listener(listeners[0]), rebind_tcp_listener(listeners[1]))
                } => ports,
                () = tokio::time::sleep(timeout) => panic!("cancelled {direction:?} fallback kept its listeners"),
            };
            if !acknowledge_rollback {
                let error = retry
                    .await
                    .expect_err("an unconfirmed close must prevent forwarding reuse");
                assert!(
                    format!("{error:#}")
                        .contains("previous SSH port forward cleanup was not confirmed"),
                    "{error:#}"
                );
                assert!(primary.command("true").status().await.unwrap().success());
                drop(release);
                drop(primary);
                cleanup.finish();
                return;
            }
            release.send(()).unwrap();
            let retry = retry.await.expect("retry on the same primary master");
            assert!(primary.command("true").status().await.unwrap().success());
            for (addr, target) in [
                (retry.control_addr(), &control),
                (retry.data_addrs()[0], &data),
            ] {
                tokio::time::timeout(timeout, async {
                    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
                    client.write_all(b"x").await.unwrap();
                    let (mut peer, _) = target.accept().await.unwrap();
                    assert_eq!(peer.read_u8().await.unwrap(), b'x');
                })
                .await
                .expect("retry must forward traffic");
            }
            retry.close().await;
            let published = open().await.unwrap();
            let (control, data) = (published.control_addr(), published.data_addrs()[0]);
            drop(published);
            tokio::time::timeout(timeout, async {
                tokio::join!(rebind_tcp_listener(control), rebind_tcp_listener(data))
            })
            .await
            .expect("dropping a published set must release both listeners");
            drop(primary);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox lacks OpenSSH")]
        #[tokio::test]
        async fn cancelled_local_fallback_releases_listeners_on_live_primary() {
            check_cancelled_primary_forwards(ssh_tunnel::ForwardDirection::Local, true).await;
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox lacks OpenSSH")]
        #[tokio::test]
        async fn cancelled_reverse_fallback_releases_listeners_on_live_primary() {
            check_cancelled_primary_forwards(ssh_tunnel::ForwardDirection::Remote, true).await;
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(rcp_nix_sandbox, ignore = "Nix sandbox lacks OpenSSH")]
        #[tokio::test]
        async fn unconfirmed_reverse_close_refuses_forwarding_reuse_on_live_primary() {
            check_cancelled_primary_forwards(ssh_tunnel::ForwardDirection::Remote, false).await;
        }

        /// OpenSSH reads `~/.ssh/config` from `getpwuid(getuid())->pw_dir` (ignoring `$HOME`), so
        /// isolated SSH-config tests prepend a minimal `ssh` wrapper in `PATH` that delegates to
        /// the real OpenSSH binary with `-F <isolated_config>`.
        #[cfg(target_os = "linux")]
        fn write_ssh_config_wrapper(dir: &std::path::Path, contents: &str) -> String {
            use std::os::unix::fs::PermissionsExt;
            let ssh_dir = dir.join(".ssh");
            std::fs::create_dir_all(&ssh_dir).unwrap();
            std::fs::set_permissions(&ssh_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
            let config_path = ssh_dir.join("config");
            std::fs::write(&config_path, contents).unwrap();
            std::fs::set_permissions(&config_path, std::fs::Permissions::from_mode(0o600)).unwrap();
            let bin_dir = dir.join("bin");
            std::fs::create_dir_all(&bin_dir).unwrap();
            let wrapper = bin_dir.join("ssh");
            let real_ssh = find_ssh_program();
            std::fs::write(
                &wrapper,
                format!(
                    "#!/bin/sh\nexec {} -F {} \"$@\"\n",
                    shell_escape(real_ssh.to_str().unwrap()),
                    shell_escape(config_path.to_str().unwrap()),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
            let existing_path = std::env::var("PATH").unwrap_or_default();
            format!("{}:{existing_path}", bin_dir.display())
        }

        #[cfg(target_os = "linux")]
        fn run_isolated_ssh_test_child(
            test_name: &str,
            marker_env: &str,
            path_env: &str,
            extra_env: &[(&str, &str)],
        ) {
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", test_name, "--nocapture"])
                .env(marker_env, "1")
                .env("PATH", path_env);
            for (k, v) in extra_env {
                cmd.env(k, v);
            }
            let output = cmd.output().expect("failed to execute isolated test child");
            assert!(
                output.status.success(),
                "isolated test child {test_name} failed ({:?}):\nstdout:\n{}\nstderr:\n{}",
                output.status.code(),
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_fork_after_authentication_config_lookup_and_nonzero_exit() {
            use std::os::unix::fs::PermissionsExt;
            const MARKER: &str = "RCP_TEST_FORK_AFTER_AUTH_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let sshd = PrivateSshd::start(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
                let home = tempfile::tempdir().unwrap();
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    &format!(
                        "Host fork-host\n\
                           HostName 127.0.0.1\n\
                           Port {}\n\
                           IdentityFile {}\n\
                           IdentitiesOnly yes\n\
                           ForkAfterAuthentication yes\n\
                           StrictHostKeyChecking no\n\
                           UserKnownHostsFile /dev/null\n",
                        sshd.addr.port(),
                        sshd.client_key.display(),
                    ),
                );
                let port_str = sshd.addr.port().to_string();
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_fork_after_authentication_config_lookup_and_nonzero_exit",
                    MARKER,
                    &path_env,
                    &[("RCP_TEST_PORT", &port_str)],
                );
                drop(sshd);
                return;
            }
            let expected_port: u16 = std::env::var("RCP_TEST_PORT").unwrap().parse().unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let session = SshSession {
                user: None,
                host: "fork-host".to_owned(),
                port: None,
            };
            // 1. `ssh -G` must succeed even when the host stanza sets ForkAfterAuthentication yes
            let resolved = ssh_tunnel::resolve_ssh_config(
                &session,
                std::time::Duration::from_secs(5),
                &cleanup,
            )
            .await
            .expect("resolve_ssh_config must override ForkAfterAuthentication=no");
            assert_eq!(resolved.target.host, "127.0.0.1");
            assert_eq!(resolved.target.port, Some(expected_port));
            // 2. `ssh -S` (AgentForwardMode::ForceOn) must stay in the foreground and preserve a
            // nonzero remote exit status instead of detaching after auth
            let dir = tempfile::tempdir().unwrap();
            let script = dir.path().join("rcpd");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            std::fs::write(
                &script,
                format!(
                    "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\nexit 42\n",
                    shell_escape(&version),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            let prepared = prepare_rcpd_with_context(
                &session,
                Some(script.to_str().unwrap()),
                false,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::ForceOn,
                None,
            )
            .await
            .unwrap();
            let process = prepared
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Destination)
                .await
                .unwrap();
            let err = wait_for_rcpd_process(process)
                .await
                .expect_err("nonzero remote exit code must be preserved through ssh -S");
            assert!(
                format!("{err:#}").contains("status code: Some(42)"),
                "expected exit code 42 in error: {err:#}"
            );
            drop(prepared);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_resolve_ssh_config_distinguishes_match_user_endpoints() {
            const MARKER: &str = "RCP_TEST_MATCH_USER_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let home = tempfile::tempdir().unwrap();
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    "Match host cluster user alice\n\
                       HostName 10.10.0.1\n\
                       Port 2201\n\
                     Match host cluster user bob\n\
                       HostName 10.10.0.2\n\
                       Port 2202\n\
                     Host cluster\n\
                       HostName 10.10.0.9\n\
                       Port 22\n",
                );
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_resolve_ssh_config_distinguishes_match_user_endpoints",
                    MARKER,
                    &path_env,
                    &[],
                );
                return;
            }
            let cleanup = RemoteCleanup::new().unwrap();
            let alice = ssh_tunnel::resolve_ssh_config(
                &SshSession {
                    user: Some("alice".to_owned()),
                    host: "cluster".to_owned(),
                    port: None,
                },
                std::time::Duration::from_secs(5),
                &cleanup,
            )
            .await
            .unwrap();
            let bob = ssh_tunnel::resolve_ssh_config(
                &SshSession {
                    user: Some("bob".to_owned()),
                    host: "cluster".to_owned(),
                    port: None,
                },
                std::time::Duration::from_secs(5),
                &cleanup,
            )
            .await
            .unwrap();
            assert_eq!(alice.target.host, "10.10.0.1");
            assert_eq!(alice.target.port, Some(2201));
            assert_eq!(bob.target.host, "10.10.0.2");
            assert_eq!(bob.target.port, Some(2202));
            assert!(
                !alice.same_endpoint(&bob),
                "Match user rules resolving different HostName/Port must not take SameHost shortcut"
            );
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        async fn test_remote_agent_forwarding_honors_strict_host_key_checking() {
            const MARKER: &str = "RCP_TEST_STRICT_HOST_KEY_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let sshd = PrivateSshd::start(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
                let home = tempfile::tempdir().unwrap();
                let known_hosts = home.path().join(".ssh/known_hosts");
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    &format!(
                        "Host strict-dest\n\
                           HostName 127.0.0.1\n\
                           Port {}\n\
                           IdentityFile {}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking yes\n\
                           UserKnownHostsFile {}\n\
                           ForwardAgent yes\n",
                        sshd.addr.port(),
                        sshd.client_key.display(),
                        known_hosts.display(),
                    ),
                );
                std::fs::write(&known_hosts, "").unwrap();
                let port_str = sshd.addr.port().to_string();
                let known_hosts_str = known_hosts.to_string_lossy().into_owned();
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_agent_forwarding_honors_strict_host_key_checking",
                    MARKER,
                    &path_env,
                    &[
                        ("RCP_TEST_PORT", &port_str),
                        ("RCP_TEST_KNOWN_HOSTS", &known_hosts_str),
                        ("RCP_TEST_HOST_PUB", &sshd.host_pub_key),
                    ],
                );
                drop(sshd);
                return;
            }
            let port: u16 = std::env::var("RCP_TEST_PORT").unwrap().parse().unwrap();
            let known_hosts =
                std::path::PathBuf::from(std::env::var("RCP_TEST_KNOWN_HOSTS").unwrap());
            let host_pub = std::env::var("RCP_TEST_HOST_PUB").unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let session = SshSession {
                user: None,
                host: "strict-dest".to_owned(),
                port: None,
            };
            // 1. Before the destination host key is trusted, both ForceOn and InheritConfig must
            // fail closed instead of silently passing StrictHostKeyChecking=no.
            for mode in [AgentForwardMode::ForceOn, AgentForwardMode::InheritConfig] {
                let err = setup_ssh_session(
                    &session,
                    &PreparationContext::uncancelled(cleanup.clone()),
                    BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                    15,
                    mode,
                )
                .await
                .expect_err(
                    "agent forwarding must reject unknown host under StrictHostKeyChecking yes",
                );
                assert!(
                    format!("{err:#}").contains("Host key verification failed"),
                    "expected host key verification failure for {mode:?}: {err:#}"
                );
            }
            // 2. After adding the host key to known_hosts, both modes must succeed.
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {host_pub}\n")).unwrap();
            for mode in [AgentForwardMode::ForceOn, AgentForwardMode::InheritConfig] {
                let managed = setup_ssh_session(
                    &session,
                    &PreparationContext::uncancelled(cleanup.clone()),
                    BootstrapDeadline::new(std::time::Duration::from_secs(5)),
                    15,
                    mode,
                )
                .await
                .unwrap_or_else(|e| {
                    panic!("expected {mode:?} to succeed after trusting host key: {e:#}")
                });
                drop(managed);
            }
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        #[expect(
            clippy::too_many_lines,
            reason = "isolated-child integration test exercising 5 sequential SSH host-key policy scenarios against one private sshd"
        )]
        async fn test_remote_host_key_verification_tofu_and_ssh_config_policies() {
            const MARKER: &str = "RCP_TEST_HOST_KEY_TOFU_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let sshd = PrivateSshd::start(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
                let home = tempfile::tempdir().unwrap();
                let alt_host_key = home.path().join("alt_host_key");
                let status = std::process::Command::new("ssh-keygen")
                    .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                    .arg(&alt_host_key)
                    .status()
                    .expect("failed to generate alternate host key");
                assert!(status.success(), "ssh-keygen failed for alternate host key");
                let wrong_pub = std::fs::read_to_string(alt_host_key.with_extension("pub"))
                    .unwrap()
                    .trim()
                    .to_owned();
                let known_hosts = home.path().join(".ssh/known_hosts");
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    &format!(
                        "Host default-host\n\
                           HostName 127.0.0.1\n\
                           Port {port}\n\
                           IdentityFile {key}\n\
                           IdentitiesOnly yes\n\
                           UserKnownHostsFile {kh}\n\
                         Host strict-host\n\
                           HostName 127.0.0.1\n\
                           Port {port}\n\
                           IdentityFile {key}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking yes\n\
                           UserKnownHostsFile {kh}\n\
                         Host insecure-host\n\
                           HostName 127.0.0.1\n\
                           Port {port}\n\
                           IdentityFile {key}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking no\n\
                           UserKnownHostsFile {kh}\n\
                         Host agent-default-host\n\
                           HostName 127.0.0.1\n\
                           Port {port}\n\
                           IdentityFile {key}\n\
                           IdentitiesOnly yes\n\
                           ForwardAgent yes\n\
                           UserKnownHostsFile {kh}\n\
                         Host pinned-alias\n\
                           HostName 127.0.0.2\n\
                           Port {port}\n\
                           IdentityFile {key}\n\
                           IdentitiesOnly yes\n\
                           UserKnownHostsFile {kh}\n\
                         Match host 127.0.0.1 originalhost pinned-alias\n\
                           StrictHostKeyChecking yes\n",
                        port = sshd.addr.port(),
                        key = sshd.client_key.display(),
                        kh = known_hosts.display(),
                    ),
                );
                std::fs::write(&known_hosts, "").unwrap();
                let port_str = sshd.addr.port().to_string();
                let known_hosts_str = known_hosts.to_string_lossy().into_owned();
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_host_key_verification_tofu_and_ssh_config_policies",
                    MARKER,
                    &path_env,
                    &[
                        ("RCP_TEST_PORT", &port_str),
                        ("RCP_TEST_KNOWN_HOSTS", &known_hosts_str),
                        ("RCP_TEST_HOST_PUB", &sshd.host_pub_key),
                        ("RCP_TEST_WRONG_PUB", &wrong_pub),
                    ],
                );
                drop(sshd);
                return;
            }
            let port: u16 = std::env::var("RCP_TEST_PORT").unwrap().parse().unwrap();
            let known_hosts =
                std::path::PathBuf::from(std::env::var("RCP_TEST_KNOWN_HOSTS").unwrap());
            let host_pub = std::env::var("RCP_TEST_HOST_PUB").unwrap();
            let wrong_pub = std::env::var("RCP_TEST_WRONG_PUB").unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let deadline = BootstrapDeadline::new(DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT);
            let make_session = |host: &str| SshSession {
                user: None,
                host: host.to_owned(),
                port: None,
            };
            // 1. default config (`StrictHostKeyChecking` omitted -> `ask`): upgraded to TOFU
            // `accept-new` when agent forwarding is off — first contact records the host key,
            // subsequent contact succeeds, and a changed host key in `known_hosts` hard-fails.
            std::fs::write(&known_hosts, "").unwrap();
            let first = setup_ssh_session(
                &make_session("default-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap_or_else(|e| panic!("TOFU first contact must succeed: {e:#}"));
            drop(first);
            let recorded = std::fs::read_to_string(&known_hosts).unwrap();
            assert!(
                !recorded.trim().is_empty(),
                "TOFU accept-new must record the new host key in known_hosts"
            );
            let second = setup_ssh_session(
                &make_session("default-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap_or_else(|e| panic!("repeat connect with recorded key must succeed: {e:#}"));
            drop(second);
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {wrong_pub}\n")).unwrap();
            let mitm_err = setup_ssh_session(
                &make_session("default-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .expect_err("TOFU accept-new must reject a changed host key");
            let mitm_msg = format!("{mitm_err:#}");
            assert!(
                mitm_msg.contains("Host key verification failed")
                    || mitm_msg.contains("REMOTE HOST IDENTIFICATION HAS CHANGED"),
                "expected host key change rejection under TOFU: {mitm_msg}"
            );
            // 2. explicit `StrictHostKeyChecking yes` is honored even when agent forwarding is off.
            std::fs::write(&known_hosts, "").unwrap();
            let strict_err = setup_ssh_session(
                &make_session("strict-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .expect_err("explicit StrictHostKeyChecking yes must reject unknown host");
            assert!(
                format!("{strict_err:#}").contains("Host key verification failed"),
                "expected host key failure for strict-host: {strict_err:#}"
            );
            assert!(
                std::fs::read_to_string(&known_hosts)
                    .unwrap()
                    .trim()
                    .is_empty(),
                "explicit StrictHostKeyChecking yes must not populate known_hosts"
            );
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {host_pub}\n")).unwrap();
            let strict_ok = setup_ssh_session(
                &make_session("strict-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap_or_else(|e| panic!("strict-host must succeed once trusted: {e:#}"));
            drop(strict_ok);
            // 3. explicit `StrictHostKeyChecking no` in `~/.ssh/config` is honored untouched.
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {wrong_pub}\n")).unwrap();
            let insecure_ok = setup_ssh_session(
                &make_session("insecure-host"),
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap_or_else(|e| panic!("explicit StrictHostKeyChecking no must succeed: {e:#}"));
            drop(insecure_ok);
            // 4. agent forwarding must NEVER upgrade default `ask` to TOFU `accept-new`.
            std::fs::write(&known_hosts, "").unwrap();
            for mode in [AgentForwardMode::ForceOn, AgentForwardMode::InheritConfig] {
                let err = setup_ssh_session(
                    &make_session("agent-default-host"),
                    &PreparationContext::uncancelled(cleanup.clone()),
                    deadline,
                    15,
                    mode,
                )
                .await
                .expect_err("agent forwarding must reject unknown host even under default ask");
                assert!(
                    format!("{err:#}").contains("Host key verification failed"),
                    "expected host key failure for agent-default-host ({mode:?}): {err:#}"
                );
            }
            assert!(
                std::fs::read_to_string(&known_hosts)
                    .unwrap()
                    .trim()
                    .is_empty(),
                "agent forwarding must not record unknown host key under default ask"
            );
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {host_pub}\n")).unwrap();
            for mode in [AgentForwardMode::ForceOn, AgentForwardMode::InheritConfig] {
                let ok = setup_ssh_session(
                    &make_session("agent-default-host"),
                    &PreparationContext::uncancelled(cleanup.clone()),
                    deadline,
                    15,
                    mode,
                )
                .await
                .unwrap_or_else(|e| {
                    panic!("agent-default-host ({mode:?}) must succeed once trusted: {e:#}")
                });
                drop(ok);
            }
            // 5. `-o HostName=<ip>` pinning must honor `Match host` `StrictHostKeyChecking yes`
            // rules even when the unpinned alias defaults to `ask`.
            let pinned_alias = make_session("pinned-alias");
            let unpinned_cfg = ssh_tunnel::resolve_ssh_config(
                &pinned_alias,
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                &cleanup,
            )
            .await
            .unwrap();
            assert_eq!(
                unpinned_cfg.strict_host_key_checking,
                ssh_tunnel::SshStrictHostKeyChecking::Ask
            );
            let pinned_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
            let pinned_cfg = ssh_tunnel::resolve_ssh_config_with_override(
                &pinned_alias,
                Some(pinned_ip),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                &cleanup,
            )
            .await
            .unwrap();
            assert_eq!(
                pinned_cfg.strict_host_key_checking,
                ssh_tunnel::SshStrictHostKeyChecking::Yes
            );
            std::fs::write(&known_hosts, "").unwrap();
            let pinned_err = setup_ssh_session_with_options(
                &pinned_alias,
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                SshConnectOptions {
                    keepalive_sec: 15,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::AcceptNewOnAsk,
                    hostname_override: Some(pinned_ip),
                },
            )
            .await
            .expect_err("Match host StrictHostKeyChecking yes must not be bypassed by pinning");
            assert!(
                format!("{pinned_err:#}").contains("Host key verification failed"),
                "expected Match host strict failure under hostname_override: {pinned_err:#}"
            );
            std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {host_pub}\n")).unwrap();
            let pinned_ok = setup_ssh_session_with_options(
                &pinned_alias,
                &PreparationContext::uncancelled(cleanup.clone()),
                deadline,
                SshConnectOptions {
                    keepalive_sec: 15,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::AcceptNewOnAsk,
                    hostname_override: Some(pinned_ip),
                },
            )
            .await
            .unwrap_or_else(|e| panic!("pinned Match host must succeed once trusted: {e:#}"));
            drop(pinned_ok);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        #[expect(
            clippy::too_many_lines,
            reason = "isolated-child integration test covering ready, startup-fail, and post-ready-fail exec-log retention"
        )]
        async fn test_remote_missing_forward_agent_socket_kept_out_of_readiness_stream() {
            use std::os::unix::fs::PermissionsExt;
            const MARKER: &str = "RCP_TEST_MISSING_AGENT_SOCK_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let sshd = PrivateSshd::start(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
                let home = tempfile::tempdir().unwrap();
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    &format!(
                        "Host missing-agent-dest\n\
                           HostName 127.0.0.1\n\
                           Port {}\n\
                           IdentityFile {}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking no\n\
                           UserKnownHostsFile /dev/null\n\
                           ForwardAgent /nonexistent/rcp-missing-agent.sock\n",
                        sshd.addr.port(),
                        sshd.client_key.display(),
                    ),
                );
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_missing_forward_agent_socket_kept_out_of_readiness_stream",
                    MARKER,
                    &path_env,
                    &[],
                );
                drop(sshd);
                return;
            }
            let dir = tempfile::tempdir().unwrap();
            let ok_script = dir.path().join("rcpd-ok");
            let fail_script = dir.path().join("rcpd-fail");
            let late_fail_script = dir.path().join("rcpd-late-fail");
            let version = crate::version::ProtocolVersion::current()
                .to_json()
                .unwrap();
            std::fs::write(
                &ok_script,
                format!(
                    "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\ncat >/dev/null\n",
                    shell_escape(&version),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&ok_script, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::write(
                &fail_script,
                format!(
                    "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'daemon startup exploded' >&2\nexit 1\n",
                    shell_escape(&version),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&fail_script, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::write(
                &late_fail_script,
                format!(
                    "#!/bin/sh\nif [ \"$1\" = \"--protocol-version\" ]; then\n  printf '%s\\n' {}\n  exit 0\nfi\nprintf '%s\\n' 'RCP_READY - 4 4' >&2\ncat >/dev/null\nprintf '%s\\n' 'daemon failed after ready' >&2\nexit 42\n",
                    shell_escape(&version),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&late_fail_script, std::fs::Permissions::from_mode(0o755))
                .unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let session = SshSession {
                user: None,
                host: "missing-agent-dest".to_owned(),
                port: None,
            };
            // 1. nonfatal local OpenSSH warning about missing ForwardAgent socket must go to `-E`
            // log rather than polluting RCP_READY on stderr, and supervised directory cleanup
            // removes control_dir (including exec-*.log) on session teardown
            let prepared_ok = prepare_rcpd_with_context(
                &session,
                Some(ok_script.to_str().unwrap()),
                false,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::InheritConfig,
                None,
            )
            .await
            .unwrap();
            let ok_control_dir = prepared_ok
                .session
                .control_path()
                .parent()
                .unwrap()
                .to_path_buf();
            let process = prepared_ok
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Destination)
                .await
                .expect("missing ForwardAgent socket must not corrupt RCP_READY handshake");
            wait_for_rcpd_process(process).await.unwrap();
            drop(prepared_ok);
            // 2. when daemon startup actually fails, local SSH diagnostics routed to `-E` are
            // retained alongside daemon stderr
            let prepared_fail = prepare_rcpd_with_context(
                &session,
                Some(fail_script.to_str().unwrap()),
                false,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::InheritConfig,
                None,
            )
            .await
            .unwrap();
            let fail_control_dir = prepared_fail
                .session
                .control_path()
                .parent()
                .unwrap()
                .to_path_buf();
            let Err(err) = prepared_fail
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Destination)
                .await
            else {
                panic!("failing rcpd script must return startup error");
            };
            let rendered = format!("{err:#}");
            assert!(
                rendered.contains("daemon startup exploded"),
                "expected daemon stderr in startup error: {rendered}"
            );
            assert!(
                rendered.contains("ssh log:") && rendered.contains("rcp-missing-agent.sock"),
                "expected local ssh -E diagnostic in startup error: {rendered}"
            );
            drop(prepared_fail);
            // 3. when PreparedRcpd is dropped before wait_for_rcpd_process observes a non-zero exit,
            // wait_for_rcpd_process must keep the session alive until exec_log has been read
            let prepared_late = prepare_rcpd_with_context(
                &session,
                Some(late_fail_script.to_str().unwrap()),
                false,
                PreparationContext::uncancelled(cleanup.clone()),
                DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT,
                DEFAULT_REMOTE_KEEPALIVE_SEC,
                AgentForwardMode::InheritConfig,
                None,
            )
            .await
            .unwrap();
            let late_control_dir = prepared_late
                .session
                .control_path()
                .parent()
                .unwrap()
                .to_path_buf();
            let late_process = prepared_late
                .spawn(&test_rcpd_config(), None, protocol::RcpdRole::Destination)
                .await
                .unwrap();
            drop(prepared_late);
            let late_err = wait_for_rcpd_process(late_process)
                .await
                .expect_err("nonzero daemon exit must fail wait_for_rcpd_process");
            let late_rendered = format!("{late_err:#}");
            assert!(
                late_rendered.contains("daemon failed after ready")
                    && late_rendered.contains("ssh log:")
                    && late_rendered.contains("rcp-missing-agent.sock"),
                "expected wait_for_rcpd_process to retain ssh -E log even after PreparedRcpd drop: {late_rendered}"
            );
            cleanup.finish();
            for dir in [&ok_control_dir, &fail_control_dir, &late_control_dir] {
                assert!(
                    !dir.exists(),
                    "supervised cleanup must remove control directory and its exec-*.log: {}",
                    dir.display()
                );
            }
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        #[expect(
            clippy::too_many_lines,
            reason = "isolated-child integration test exercising 7 sequential load-balanced SSH tunnel verification scenarios"
        )]
        async fn test_remote_load_balanced_alias_pins_node_rejects_mismatched_extra_and_reports_limitation()
         {
            use std::os::unix::fs::PermissionsExt;
            const MARKER: &str = "RCP_TEST_LOAD_BALANCED_SSH_CHILD";
            if std::env::var_os(MARKER).is_none() {
                let loopback = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
                let sshd_a = PrivateSshd::start_with_options(loopback, Some("node-a"), None);
                let sshd_a_port2 = PrivateSshd::start_with_options(loopback, Some("node-a"), None);
                let sshd_b = PrivateSshd::start_with_options(loopback, Some("node-b"), None);
                let sshd_no_shell =
                    PrivateSshd::start_with_options(loopback, None, Some("/bin/false"));
                let home = tempfile::tempdir().unwrap();
                let counter_file = home.path().join("lb-counter");
                let router_script = home.path().join("lb-proxy.py");
                // routes 1st connection to sshd_a (node-a) and subsequent connections to sshd_b
                // (node-b), simulating a load-balanced SSH login hostname; direct IP connections
                // (Host localhost) bypass the load balancer.
                let router_body = format!(
                    concat!(
                        "#!/usr/bin/env python3\n",
                        "import fcntl, os, select, socket, sys\n",
                        "counter_path = {counter:?}\n",
                        "with open(counter_path, 'a+') as f:\n",
                        "    fcntl.flock(f.fileno(), fcntl.LOCK_EX)\n",
                        "    f.seek(0)\n",
                        "    n = int(f.read().strip() or '0')\n",
                        "    f.seek(0)\n",
                        "    f.truncate()\n",
                        "    f.write(str(n + 1))\n",
                        "    f.flush()\n",
                        "port = {port_a} if n == 0 else {port_b}\n",
                        "s = socket.create_connection(('127.0.0.1', port))\n",
                        "stdin_fd = sys.stdin.fileno()\n",
                        "stdout_fd = sys.stdout.fileno()\n",
                        "sock_fd = s.fileno()\n",
                        "while True:\n",
                        "    r, _, _ = select.select([stdin_fd, sock_fd], [], [])\n",
                        "    if stdin_fd in r:\n",
                        "        data = os.read(stdin_fd, 65536)\n",
                        "        if not data:\n",
                        "            break\n",
                        "        s.sendall(data)\n",
                        "    if sock_fd in r:\n",
                        "        data = s.recv(65536)\n",
                        "        if not data:\n",
                        "            break\n",
                        "        os.write(stdout_fd, data)\n",
                    ),
                    counter = counter_file.to_string_lossy(),
                    port_a = sshd_a.addr.port(),
                    port_b = sshd_b.addr.port(),
                );
                std::fs::write(&router_script, router_body).unwrap();
                std::fs::set_permissions(&router_script, std::fs::Permissions::from_mode(0o755))
                    .unwrap();
                let path_env = write_ssh_config_wrapper(
                    home.path(),
                    &format!(
                        "Host lb-cluster\n\
                           HostName lb-cluster\n\
                           ProxyCommand {} %h %p\n\
                           IdentityFile {}\n\
                           IdentityFile {}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking no\n\
                           UserKnownHostsFile /dev/null\n\
                         Host localhost\n\
                           HostName 127.0.0.1\n\
                           Port {}\n\
                           IdentityFile {}\n\
                           IdentityFile {}\n\
                           IdentityFile {}\n\
                           IdentityFile {}\n\
                           IdentitiesOnly yes\n\
                           StrictHostKeyChecking no\n\
                           UserKnownHostsFile /dev/null\n",
                        router_script.display(),
                        sshd_a.client_key.display(),
                        sshd_b.client_key.display(),
                        sshd_b.addr.port(),
                        sshd_a.client_key.display(),
                        sshd_a_port2.client_key.display(),
                        sshd_b.client_key.display(),
                        sshd_no_shell.client_key.display(),
                    ),
                );
                let port_a = sshd_a.addr.port().to_string();
                let port_a2 = sshd_a_port2.addr.port().to_string();
                let port_b = sshd_b.addr.port().to_string();
                let port_noshell = sshd_no_shell.addr.port().to_string();
                run_isolated_ssh_test_child(
                    "tests::localhost_ssh_tests::test_remote_load_balanced_alias_pins_node_rejects_mismatched_extra_and_reports_limitation",
                    MARKER,
                    &path_env,
                    &[
                        ("RCP_TEST_PORT_A", &port_a),
                        ("RCP_TEST_PORT_A2", &port_a2),
                        ("RCP_TEST_PORT_B", &port_b),
                        ("RCP_TEST_PORT_NOSHELL", &port_noshell),
                    ],
                );
                drop(sshd_a);
                drop(sshd_a_port2);
                drop(sshd_b);
                drop(sshd_no_shell);
                return;
            }
            let port_a: u16 = std::env::var("RCP_TEST_PORT_A").unwrap().parse().unwrap();
            let port_a2: u16 = std::env::var("RCP_TEST_PORT_A2").unwrap().parse().unwrap();
            let port_b: u16 = std::env::var("RCP_TEST_PORT_B").unwrap().parse().unwrap();
            let port_noshell: u16 = std::env::var("RCP_TEST_PORT_NOSHELL")
                .unwrap()
                .parse()
                .unwrap();
            let cleanup = RemoteCleanup::new().unwrap();
            let tcp_config = TcpConfig::default();
            let ctrl_listener = create_tcp_control_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let data_listener = create_tcp_data_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let target_control = ctrl_listener.local_addr().unwrap();
            let target_data = data_listener.local_addr().unwrap();
            let lb_session = SshSession {
                user: None,
                host: "lb-cluster".to_owned(),
                port: None,
            };
            // connection 1 through `lb-cluster` lands on sshd_a (node A)
            let primary = setup_ssh_session(
                &lb_session,
                &PreparationContext::uncancelled(cleanup.clone()),
                BootstrapDeadline::new(std::time::Duration::from_secs(10)),
                15,
                AgentForwardMode::Off,
            )
            .await
            .unwrap();
            let (peer_a, endpoint_a) =
                probe_peer_identity_and_endpoint(&primary, std::time::Duration::from_secs(5))
                    .await
                    .unwrap();
            assert_eq!(peer_a.hostname, "node-a");
            assert_eq!(peer_a.ssh_server_port, Some(port_a));
            assert_eq!(
                endpoint_a,
                Some(std::net::SocketAddr::from((
                    std::net::Ipv4Addr::LOCALHOST,
                    port_a
                )))
            );
            // 1. 2-host extra tunnels through `lb-cluster` land on sshd_b (port_b != port_a);
            // peer verification MUST reject them before advertising their ports (leaving only
            // tunnel #1 on node A).
            let tunnels = ssh_tunnel::SshTunnelSet::open_on_existing_session(
                ssh_tunnel::ForwardDirection::Local,
                &primary,
                &lb_session,
                target_control,
                Some(target_data),
                3,
                ssh_tunnel::SshAddressFamily::Any,
                Some(&peer_a),
                None,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .unwrap();
            assert_eq!(
                tunnels.data_addrs().len(),
                1,
                "extra tunnels landing on node B must be dropped and never advertised"
            );
            tunnels.close().await;
            // 2. 3-host with concrete node endpoint pins directly to node A (port_a) even when
            // the configured target (`localhost` -> port_b) would otherwise reach node B.
            let pinned_tunnels = ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
                &protocol::SshTarget {
                    user: None,
                    host: "localhost".to_owned(),
                    port: Some(port_b),
                },
                target_control,
                Some(target_data),
                2,
                None,
                Some(&peer_a),
                endpoint_a,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .expect("3-host tunnel with reachable source_node_endpoint must pin to node A");
            assert_eq!(pinned_tunnels.data_addrs().len(), 2);
            pinned_tunnels.close().await;
            // 3. 3-host when node pinning is unavailable and alias routes to node B must fail
            // explicitly with a load-balanced hostname diagnostic naming both peers.
            let err = ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
                &protocol::SshTarget {
                    user: None,
                    host: "lb-cluster".to_owned(),
                    port: None,
                },
                target_control,
                Some(target_data),
                2,
                None,
                Some(&peer_a),
                None,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .expect_err("3-host tunnel landing on node B must report load-balanced mismatch");
            let rendered = format!("{err:#}");
            assert!(
                rendered.contains("load-balanced SSH hostname")
                    && rendered.contains("node-b")
                    && rendered.contains("node-a"),
                "expected explicit load-balanced mismatch diagnostic: {rendered}"
            );
            // 6. port translation on the same node (same hostname, boot_id, net_ns, different
            // sshd ingress port port_a2 != port_a) must be accepted
            let translated_tunnels = ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
                &protocol::SshTarget {
                    user: None,
                    host: "localhost".to_owned(),
                    port: Some(port_a2),
                },
                target_control,
                Some(target_data),
                2,
                None,
                Some(&peer_a),
                None,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .expect("same node behind a different SSH ingress port must match when boot_id+net_ns agree");
            assert_eq!(translated_tunnels.data_addrs().len(), 2);
            translated_tunnels.close().await;
            // 7. forwarding-only account refusing shell probe must fail closed on primary 3-host
            // tunnel rather than forwarding to an unverified loopback endpoint
            let unverified_err = ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
                &protocol::SshTarget {
                    user: None,
                    host: "localhost".to_owned(),
                    port: Some(port_noshell),
                },
                target_control,
                Some(target_data),
                2,
                None,
                Some(&peer_a),
                None,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .expect_err("primary 3-host tunnel must fail closed when peer identity probe fails");
            let unverified_rendered = format!("{unverified_err:#}");
            assert!(
                unverified_rendered
                    .contains("could not verify that it reached the peer running source rcpd"),
                "expected actionable unverified-peer routing error: {unverified_rendered}"
            );
            // 4. when a speculative node_endpoint points to the wrong peer (sshd_b) while the
            // configured session reaches node A, extra tunnels must drop the mismatched pinned
            // connection and fall back to the configured session to open verified extra tunnels
            let direct_node_a = SshSession {
                user: None,
                host: "localhost".to_owned(),
                port: Some(port_a),
            };
            let wrong_endpoint =
                std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port_b));
            let fallback_tunnels = ssh_tunnel::SshTunnelSet::open_on_existing_session(
                ssh_tunnel::ForwardDirection::Local,
                &primary,
                &direct_node_a,
                target_control,
                Some(target_data),
                2,
                ssh_tunnel::SshAddressFamily::Any,
                Some(&peer_a),
                Some(wrong_endpoint),
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .expect("mismatched pinned extra tunnel must fall back to configured session");
            assert_eq!(
                fallback_tunnels.data_addrs().len(),
                2,
                "fallback to configured session must open verified extra tunnel on node A"
            );
            fallback_tunnels.close().await;
            // 5. when expected_peer is unavailable, open_on_existing_session must not open
            // unverified extra tunnels and must preserve requested_tunnels for notice reporting
            let unverified_tunnels = ssh_tunnel::SshTunnelSet::open_on_existing_session(
                ssh_tunnel::ForwardDirection::Remote,
                &primary,
                &direct_node_a,
                target_control,
                Some(target_data),
                3,
                ssh_tunnel::SshAddressFamily::Any,
                None,
                None,
                15,
                std::time::Duration::from_secs(10),
                &cleanup,
                &[],
            )
            .await
            .unwrap();
            assert_eq!(unverified_tunnels.data_addrs().len(), 1);
            assert_eq!(
                unverified_tunnels.format_tunnel_summary(),
                "1 of 3 requested parallel tunnels"
            );
            unverified_tunnels.close().await;
            drop(primary);
            cleanup.finish();
        }

        #[cfg(target_os = "linux")]
        #[cfg_attr(
            rcp_nix_sandbox,
            ignore = "Nix sandbox lacks the SSH client and authenticated localhost service"
        )]
        #[tokio::test]
        #[expect(
            clippy::too_many_lines,
            reason = "isolated-child SIGKILL lifecycle test keeping child setup and parent verification inline"
        )]
        async fn test_remote_abrupt_sigkill_terminates_owned_ssh_tunnels_and_listeners() {
            const MARKER: &str = "RCP_TEST_TUNNEL_SIGKILL_CHILD";
            if std::env::var_os(MARKER).is_some() {
                let port: u16 = std::env::var("RCP_TEST_PORT").unwrap().parse().unwrap();
                let target_control: std::net::SocketAddr = std::env::var("RCP_TEST_TARGET_CONTROL")
                    .unwrap()
                    .parse()
                    .unwrap();
                let target_data: std::net::SocketAddr = std::env::var("RCP_TEST_TARGET_DATA")
                    .unwrap()
                    .parse()
                    .unwrap();
                let cleanup = RemoteCleanup::new().unwrap();
                let tunnels = ssh_tunnel::SshTunnelSet::open_direct_local_tunnels(
                    &protocol::SshTarget {
                        user: None,
                        host: "sigkill-src".to_owned(),
                        port: Some(port),
                    },
                    target_control,
                    Some(target_data),
                    2,
                    None,
                    None,
                    None,
                    15,
                    std::time::Duration::from_secs(10),
                    &cleanup,
                    &[],
                )
                .await
                .unwrap();
                let pids: Vec<String> = tunnels
                    .owned_session_pids()
                    .into_iter()
                    .map(|p| p.to_string())
                    .collect();
                assert_eq!(pids.len(), 2, "expected 2 owned ssh -M -N children");
                println!("READY {} {}", tunnels.control_addr(), pids.join(","));
                std::future::pending::<()>().await;
                unreachable!();
            }
            let mut sshd = PrivateSshd::start(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
            let home = tempfile::tempdir().unwrap();
            let path_env = write_ssh_config_wrapper(
                home.path(),
                &format!(
                    "Host sigkill-src\n\
                       HostName 127.0.0.1\n\
                       Port {}\n\
                       IdentityFile {}\n\
                       IdentitiesOnly yes\n\
                       StrictHostKeyChecking no\n\
                       UserKnownHostsFile /dev/null\n",
                    sshd.addr.port(),
                    sshd.client_key.display(),
                ),
            );
            let tcp_config = TcpConfig::default();
            let ctrl_listener = create_tcp_control_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let data_listener = create_tcp_data_listener(&tcp_config, Some("127.0.0.1"))
                .await
                .unwrap();
            let target_control = ctrl_listener.local_addr().unwrap();
            let target_data = data_listener.local_addr().unwrap();
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::localhost_ssh_tests::test_remote_abrupt_sigkill_terminates_owned_ssh_tunnels_and_listeners",
                    "--nocapture",
                ])
                .env(MARKER, "1")
                .env("PATH", &path_env)
                .env("RCP_TEST_PORT", sshd.addr.port().to_string())
                .env("RCP_TEST_TARGET_CONTROL", target_control.to_string())
                .env("RCP_TEST_TARGET_DATA", target_data.to_string())
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::inherit())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let mut reader = tokio::io::BufReader::new(stdout);
            let mut ready_line = String::new();
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                use tokio::io::AsyncBufReadExt;
                loop {
                    ready_line.clear();
                    let n = reader.read_line(&mut ready_line).await.unwrap();
                    assert!(n > 0, "lifecycle child exited before printing READY");
                    if ready_line.starts_with("READY ") {
                        break;
                    }
                }
            })
            .await
            .expect("timed out waiting for lifecycle child READY line");
            let parts: Vec<&str> = ready_line.split_whitespace().collect();
            assert_eq!(parts.len(), 3, "unexpected READY line: {ready_line:?}");
            let control_addr: std::net::SocketAddr = parts[1].parse().unwrap();
            let ssh_pids: Vec<u32> = parts[2]
                .split(',')
                .map(|p| p.parse::<u32>().unwrap())
                .collect();
            assert_eq!(ssh_pids.len(), 2);
            // capture process identities while both ssh -M -N children are running
            let tracked: Vec<(std::path::PathBuf, String)> = ssh_pids
                .iter()
                .map(|pid| {
                    let proc_path = std::path::PathBuf::from(format!("/proc/{pid}"));
                    let start = linux_process_start_time(&proc_path)
                        .unwrap_or_else(|| panic!("expected ssh child pid {pid} to be running"));
                    (proc_path, start)
                })
                .collect();
            // confirm the -L listener is live and forwards to target_control before SIGKILL
            let probe_connect = connect_tcp_control(control_addr, &tcp_config).await;
            assert!(
                probe_connect.is_ok(),
                "expected -L listener {control_addr} to accept connections before SIGKILL"
            );
            drop(probe_connect);
            // abruptly terminate the child with SIGKILL (no Rust Drop runs) while sshd stays healthy
            child.kill().await.unwrap();
            // verify every ssh -M -N tunnel process exits promptly via PR_SET_PDEATHSIG(SIGTERM)
            for (proc_path, start_time) in &tracked {
                assert!(
                    wait_for_process_identity_to_disappear(proc_path, start_time).await,
                    "ssh tunnel process {} survived abrupt SIGKILL of its owning process",
                    proc_path.display()
                );
            }
            // verify the -L listening port stopped accepting connections while sshd stays healthy
            assert!(
                connect_tcp_control_with_timeout(
                    control_addr,
                    &tcp_config,
                    std::time::Duration::from_secs(1),
                )
                .await
                .is_err(),
                "-L listener {control_addr} must close after owning process is SIGKILLed"
            );
            assert!(
                sshd.is_alive(),
                "source sshd must remain healthy throughout the lifecycle test"
            );
        }
    }

    #[test]
    fn parse_peer_identity_probe_output_handles_banners_and_rejects_malformed() {
        let valid = "RCP_PEER\tnode01\t11111111-1111-1111-1111-111111111111\tnet:[4026531992]\t10.0.0.1 54321 10.0.0.2 2222\n";
        let (peer, endpoint) = parse_peer_identity_probe_output(valid).unwrap();
        assert_eq!(peer.hostname, "node01");
        assert_eq!(
            peer.boot_id.as_deref(),
            Some("11111111-1111-1111-1111-111111111111")
        );
        assert_eq!(peer.net_ns.as_deref(), Some("net:[4026531992]"));
        assert_eq!(peer.ssh_server_port, Some(2222));
        assert_eq!(endpoint, Some("10.0.0.2:2222".parse().unwrap()));
        // shell banner lines before RCP_PEER must not corrupt the parsed peer identity
        let with_banner = "Welcome to cluster login!\nLast login: Mon Jan 1\nRCP_PEER\tnode02\t\t\t::1 50000 ::1 22\n";
        let (peer, endpoint) = parse_peer_identity_probe_output(with_banner).unwrap();
        assert_eq!(peer.hostname, "node02");
        assert_eq!(peer.boot_id, None);
        assert_eq!(peer.net_ns, None);
        assert_eq!(peer.ssh_server_port, Some(22));
        assert_eq!(endpoint, Some("[::1]:22".parse().unwrap()));
        // empty, untagged, truncated, extra-field, and empty-hostname outputs must fail
        for bad in [
            "",
            "\n",
            "node01\tboot\tnet\t10.0.0.1 1 10.0.0.2 22\n",
            "RCP_PEER\tnode01\tonly-two\n",
            "RCP_PEER\tnode01\ta\tb\tc\textra\n",
            "RCP_PEER\t\tboot\tnet\t10.0.0.1 1 10.0.0.2 22\n",
        ] {
            assert!(
                parse_peer_identity_probe_output(bad).is_err(),
                "malformed probe output must be rejected: {bad:?}"
            );
        }
    }

    #[test]
    fn peer_identity_probe_script_matches_local_identity_and_ssh_connection() {
        let output = std::process::Command::new("sh")
            .args(["-c", PEER_IDENTITY_PROBE_SCRIPT])
            .env("SSH_CONNECTION", "192.0.2.1 54321 192.0.2.2 2222")
            .output()
            .expect("sh probe script should execute");
        assert!(
            output.status.success(),
            "probe script failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.stderr.is_empty(),
            "probe script should not write stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (peer, endpoint) = parse_peer_identity_probe_output(&stdout).unwrap();
        let (local, _) = protocol::PeerIdentity::current();
        assert_eq!(peer.hostname, local.hostname);
        assert_eq!(peer.boot_id, local.boot_id);
        assert_eq!(peer.net_ns, local.net_ns);
        assert_eq!(peer.ssh_server_port, Some(2222));
        assert_eq!(endpoint, Some("192.0.2.2:2222".parse().unwrap()));
        // verify fallback when SSH_CONNECTION is unset
        let unset = std::process::Command::new("sh")
            .args(["-c", PEER_IDENTITY_PROBE_SCRIPT])
            .env_remove("SSH_CONNECTION")
            .output()
            .expect("sh probe script should execute without SSH_CONNECTION");
        assert!(unset.status.success());
        assert!(unset.stderr.is_empty());
        let (peer_unset, endpoint_unset) =
            parse_peer_identity_probe_output(&String::from_utf8(unset.stdout).unwrap()).unwrap();
        assert_eq!(peer_unset.hostname, local.hostname);
        assert_eq!(peer_unset.ssh_server_port, None);
        assert_eq!(endpoint_unset, None);
    }

    #[test]
    fn rejects_effective_streams_above_tokio_semaphore_capacity() {
        let too_many = tokio::sync::Semaphore::MAX_PERMITS.checked_add(1).unwrap();
        let error = resolve_remote_concurrency(
            common::ConcurrencyLimit::Unlimited,
            std::num::NonZeroUsize::new(too_many).unwrap(),
            std::num::NonZeroUsize::new(1).unwrap(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("Tokio semaphore maximum"));
    }

    #[test]
    fn rejects_nonoverflowing_pending_capacity_above_tokio_maximum() {
        let half_plus_one = tokio::sync::Semaphore::MAX_PERMITS / 2 + 1;
        let error = resolve_remote_concurrency(
            common::ConcurrencyLimit::Unlimited,
            std::num::NonZeroUsize::new(half_plus_one).unwrap(),
            std::num::NonZeroUsize::new(2).unwrap(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("pending file capacity"));
    }

    #[test]
    fn readiness_records_report_negotiated_file_and_stream_limits() {
        let fingerprint_hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let cases = [
            (
                "RCP_READY - 8 8".to_string(),
                common::ConcurrencyLimit::Limited(nonzero(8)),
                nonzero(8),
                None,
            ),
            (
                "RCP_READY - unlimited 100".to_string(),
                common::ConcurrencyLimit::Unlimited,
                nonzero(100),
                None,
            ),
            (
                format!("RCP_READY {fingerprint_hex} 32 16"),
                common::ConcurrencyLimit::Limited(nonzero(32)),
                nonzero(16),
                Some(tls::fingerprint_from_hex(fingerprint_hex).unwrap()),
            ),
        ];
        for (record, expected_files, expected_streams, expected_fingerprint) in cases {
            let parsed = parse_rcpd_readiness(&record).unwrap();
            assert_eq!(parsed.fingerprint, expected_fingerprint);
            assert_eq!(parsed.files_in_flight, expected_files);
            assert_eq!(parsed.max_connections, expected_streams);
            let concurrency =
                resolve_remote_concurrency(expected_files, expected_streams, nonzero(1)).unwrap();
            assert_eq!(
                format_rcpd_readiness(expected_fingerprint.as_ref(), concurrency),
                record
            );
        }
    }

    #[test]
    fn readiness_records_reject_invalid_limit_tokens_and_legacy_formats() {
        for record in [
            "RCP_READY - 0 1",
            "RCP_READY - automatic 1",
            "RCP_READY - 1 0",
            "RCP_READY not-a-fingerprint 1 1",
            "RCP_READY - 4",
            "RCP_READY - 4 4 extra",
            "RCP_TCP 127.0.0.1:1234 4 4",
            "RCP_TLS 127.0.0.1:1234 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef 4 4",
        ] {
            assert!(
                parse_rcpd_readiness(record).is_err(),
                "invalid readiness record was accepted: {record}"
            );
        }
    }

    #[test]
    fn ssh_master_args_configure_server_alive_for_keepalive_budget() {
        let session = SshSession::local();
        let log = std::path::Path::new("/tmp/log");
        let socket = std::path::Path::new("/tmp/master");
        let opts = |keepalive_sec, agent_forward| SshConnectOptions {
            keepalive_sec,
            agent_forward,
            host_key_policy: HostKeyPolicy::AcceptNew,
            hostname_override: None,
        };
        let render = |connect_opts| -> Vec<String> {
            ssh_master_args(&session, log, socket, connect_opts)
                .into_iter()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect()
        };
        let has_opt = |args: &[String], opt: &str| args.windows(2).any(|pair| pair == ["-o", opt]);
        let has_prefix = |args: &[String], prefix: &str| args.iter().any(|a| a.starts_with(prefix));
        let disabled = render(opts(0, AgentForwardMode::Off));
        for expected in [
            "StrictHostKeyChecking=accept-new",
            "ClearAllForwardings=yes",
            "ExitOnForwardFailure=no",
            "GatewayPorts=no",
            "Tunnel=no",
            "PermitLocalCommand=no",
            "ForwardAgent=no",
            "ServerAliveInterval=0",
        ] {
            assert!(
                has_opt(&disabled, expected),
                "ssh_master_args must set -o {expected}: {disabled:?}"
            );
        }
        assert!(!disabled.iter().any(|arg| arg == "StrictHostKeyChecking=no"));
        assert!(!has_prefix(&disabled, "ServerAliveCountMax="));
        assert_eq!(
            disabled
                .iter()
                .rev()
                .take(2)
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["localhost", "--"],
            "ssh_master_args must delimit hostname with `--`: {disabled:?}"
        );
        let inherit = render(opts(0, AgentForwardMode::InheritConfig));
        assert!(!has_prefix(&inherit, "ForwardAgent="));
        assert!(!has_prefix(&inherit, "StrictHostKeyChecking="));
        let with_agent = render(opts(0, AgentForwardMode::ForceOn));
        assert!(has_opt(&with_agent, "ForwardAgent=yes"));
        assert!(!has_prefix(&with_agent, "StrictHostKeyChecking="));
        let honor_no_agent = render(SshConnectOptions {
            host_key_policy: HostKeyPolicy::HonorConfig,
            ..opts(0, AgentForwardMode::Off)
        });
        assert!(has_opt(&honor_no_agent, "ForwardAgent=no"));
        assert!(!has_prefix(&honor_no_agent, "StrictHostKeyChecking="));
        let unresolved = render(SshConnectOptions {
            host_key_policy: HostKeyPolicy::AcceptNewOnAsk,
            ..opts(0, AgentForwardMode::Off)
        });
        assert!(!has_prefix(&unresolved, "StrictHostKeyChecking="));
        let pinned = render(SshConnectOptions {
            hostname_override: Some(std::net::IpAddr::V4(std::net::Ipv4Addr::new(
                10, 20, 30, 40,
            ))),
            ..opts(0, AgentForwardMode::Off)
        });
        assert!(has_opt(&pinned, "HostName=10.20.30.40"));
        let fast = render(opts(5, AgentForwardMode::Off));
        assert!(has_opt(&fast, "ServerAliveInterval=1"));
        assert!(has_opt(&fast, "ServerAliveCountMax=4"));
        let default_args = render(opts(120, AgentForwardMode::Off));
        assert!(has_opt(&default_args, "ServerAliveInterval=20"));
        assert!(has_opt(&default_args, "ServerAliveCountMax=5"));
    }

    #[tokio::test]
    async fn resolve_effective_host_key_policy_propagates_cancellation() {
        let cancellation = tokio_util::sync::CancellationToken::new();
        cancellation.cancel();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::new(cancellation, cleanup.clone());
        let err = resolve_effective_host_key_policy(
            &SshSession::local(),
            None,
            &preparation,
            BootstrapDeadline::new(std::time::Duration::from_secs(5)),
        )
        .await
        .expect_err("pre-cancelled preparation must fail instead of falling back to HonorConfig");
        assert!(
            err.downcast_ref::<PeerPreparationCancelled>().is_some(),
            "expected preparation cancellation error, got: {err:#}"
        );
        drop(preparation);
        cleanup.finish();
    }

    #[tokio::test]
    async fn empty_startup_refusal_reports_missing_diagnostic() {
        for record in ["RCP_ERROR\n", "RCP_ERROR \n"] {
            let mut reader = tokio::io::BufReader::new(record.as_bytes());
            let error = read_rcpd_startup_record(&mut reader)
                .await
                .expect_err("an empty startup refusal must fail");
            assert!(
                format!("{error:#}").contains("rcpd refused startup without a diagnostic"),
                "empty refusal was misclassified for {record:?}: {error:#}"
            );
        }
    }

    #[tokio::test]
    async fn startup_error_prefix_requires_a_token_boundary() {
        let mut reader = tokio::io::BufReader::new(b"RCP_ERRORfoo\n".as_slice());
        let error = read_rcpd_startup_record(&mut reader)
            .await
            .expect_err("an unknown readiness token must fail");
        assert!(
            !format!("{error:#}").contains("rcpd refused startup"),
            "a prefix collision was treated as a typed refusal: {error:#}"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_remote_cancelled_ssh_setup_terminates_its_launcher() {
        use std::os::unix::fs::PermissionsExt;

        let directory = std::env::temp_dir().join(format!(
            "rcp-ssh-launcher-{}-{:016x}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir(&directory).unwrap();
        let launcher = directory.join("ssh");
        let pid_file = directory.join("pid");
        let args_file = directory.join("args");
        std::fs::write(
            &launcher,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > {}\ncase \" $* \" in *\" ForkAfterAuthentication=no \"*) no_fork=yes ;; esac\ncase \" $* \" in *\" ControlPersist=no \"*) no_persist=yes ;; esac\nif [ \"$no_fork\" != yes ] || [ \"$no_persist\" != yes ]; then\n  setsid sh -c 'trap \"\" HUP TERM; printf \"%s\\n\" \"$$\" > \"$1\"; exec sleep 30' sh {} &\n  while [ ! -s {} ]; do sleep 0.01; done\n  sleep 0.2\n  exit 0\nfi\nprintf '%s\\n' \"$$\" > {}\nexec sleep 30\n",
                shell_escape(args_file.to_str().unwrap()),
                shell_escape(pid_file.to_str().unwrap()),
                shell_escape(pid_file.to_str().unwrap()),
                shell_escape(pid_file.to_str().unwrap()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        let session = SshSession::local();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::new(cancellation.clone(), cleanup.clone());
        let setup = tokio::spawn(async move {
            setup_ssh_session_with_program(
                &session,
                &preparation,
                &launcher,
                BootstrapDeadline::new(DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT),
                SshConnectOptions {
                    keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::HonorConfig,
                    hostname_override: None,
                },
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while std::fs::read_to_string(&pid_file).map_or(true, |pid| pid.trim().is_empty()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fake SSH launcher must start");
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let process = std::path::PathBuf::from(format!("/proc/{}", pid.trim()));
        assert!(process.exists(), "fake SSH launcher must still be running");
        let start_time = linux_process_start_time(&process)
            .expect("fake SSH launcher must expose a process identity");
        let arguments = std::fs::read_to_string(&args_file).unwrap();
        let control_directory = ssh_control_directory_from_arguments(&arguments);
        assert!(control_directory.exists());
        cancellation.cancel();
        let Err(error) = setup.await.unwrap() else {
            panic!("cancelled SSH setup unexpectedly succeeded");
        };
        assert!(
            error
                .to_string()
                .contains("cancelled because peer preparation failed")
        );
        assert!(
            arguments.contains("ForkAfterAuthentication=no")
                && arguments.contains("ControlPersist=no"),
            "launcher must override SSH config that could background the owned master: {arguments}"
        );
        cleanup.finish();
        if !wait_for_process_identity_to_disappear(&process, &start_time).await {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid.trim()])
                .status();
            panic!("cancelling SSH setup left its launcher unreaped");
        }
        assert!(
            !control_directory.exists(),
            "cancelled SSH setup must remove its private control directory"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_remote_cancelled_ssh_setup_at_reply_delivery_preserves_directory_until_child_exits()
     {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let launcher = directory.path().join("ssh");
        let pid_file = directory.path().join("pid");
        std::fs::write(
            &launcher,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$$\" > {}\nexec sleep 30\n",
                shell_escape(pid_file.to_str().unwrap()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (hook_hit_tx, hook_hit_rx) = std::sync::mpsc::channel::<std::path::PathBuf>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let session = SshSession::local();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let cleanup = RemoteCleanup::new().unwrap();
        cleanup.set_spawn_reply_hook(Box::new(move |dir: &std::path::Path| {
            let _ = hook_hit_tx.send(dir.to_path_buf());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
        }));
        let preparation = PreparationContext::new(cancellation.clone(), cleanup.clone());
        let setup = tokio::spawn(async move {
            setup_ssh_session_with_program(
                &session,
                &preparation,
                &launcher,
                BootstrapDeadline::new(DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT),
                SshConnectOptions {
                    keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::HonorConfig,
                    hostname_override: None,
                },
            )
            .await
        });
        // wait until supervisor has spawned the child and reached the reply-delivery gate
        let control_directory = tokio::task::spawn_blocking(move || {
            hook_hit_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("spawn reply hook must fire after supervisor spawns child")
        })
        .await
        .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while std::fs::read_to_string(&pid_file).map_or(true, |pid| pid.trim().is_empty()) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fake SSH launcher must write pid");
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let process = std::path::PathBuf::from(format!("/proc/{}", pid.trim()));
        let start_time = linux_process_start_time(&process)
            .expect("fake SSH launcher must be running at reply-delivery gate");
        // cancel setup BEFORE reply delivery completes; setup returns immediately while the single
        // SupervisedSshMaster still owns both child and control_directory on the supervisor thread
        cancellation.cancel();
        let Err(err) = setup.await.unwrap() else {
            panic!("cancelled SSH setup unexpectedly succeeded");
        };
        assert!(err.to_string().contains("cancelled"));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            linux_process_start_time(&process).as_deref() == Some(start_time.as_str()),
            "child must still be alive while reply-delivery gate holds SupervisedSshMaster"
        );
        assert!(
            control_directory.exists(),
            "control directory must NOT be removed while its SSH child is still running"
        );
        // release reply delivery: reply.send fails -> SupervisedSshMaster::drop kills/reaps child
        // and only then removes control_directory
        let _ = release_tx.send(());
        cleanup.finish();
        assert!(
            wait_for_process_identity_to_disappear(&process, &start_time).await,
            "releasing reply delivery must kill and reap the abandoned SSH child"
        );
        assert!(
            !control_directory.exists(),
            "control directory must be removed after the SSH child has been reaped"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn read_exec_log_bounded_times_out_on_stalled_fifo_without_hanging() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("exec-stalled.log");
        let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // safety: `c_path` is a valid NUL-terminated path for `mkfifo`.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let cleanup = RemoteCleanup::new().unwrap();
        let started = std::time::Instant::now();
        // opening a FIFO with no writer blocks `open(O_RDONLY)` indefinitely, simulating a stalled
        // filesystem; read_exec_log_bounded must return None promptly when its budget expires
        let result = read_exec_log_bounded(
            Some(cleanup.clone()),
            Some(&fifo),
            std::time::Duration::from_millis(150),
        )
        .await;
        assert!(result.is_none(), "stalled log read must time out to None");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "bounded log read must not hang: elapsed={:?}",
            started.elapsed()
        );
        // open and immediately close the write end so the disposable worker receives EOF and
        // retires cleanly before cleanup.finish_with_grace returns
        drop(std::fs::OpenOptions::new().write(true).open(&fifo).unwrap());
        let finish_started = std::time::Instant::now();
        assert!(
            cleanup.finish_with_grace(std::time::Duration::from_secs(2)),
            "disposable worker must retire cleanly once the FIFO write end closes"
        );
        assert!(
            finish_started.elapsed() < std::time::Duration::from_secs(1),
            "cleanup.finish_with_grace must not stall after FIFO writer closes: elapsed={:?}",
            finish_started.elapsed()
        );
    }

    #[test]
    fn ssh_mux_exec_args_preserve_quoting_and_agent_forward_mode() {
        let session = SshSession {
            user: Some("alice".to_owned()),
            host: "[2001:db8::1]".to_owned(),
            port: Some(2222),
        };
        let control = std::path::Path::new("/tmp/ctrl/master");
        let exec_log = std::path::Path::new("/tmp/ctrl/exec-0.log");
        let rcpd_args = vec![
            "--role".to_owned(),
            "destination".to_owned(),
            "--timings=/tmp/with spaces/t".to_owned(),
        ];
        let off: Vec<String> = ssh_mux_exec_args(
            &session,
            control,
            exec_log,
            AgentForwardMode::Off,
            "/usr/bin/rcpd",
            &rcpd_args,
        )
        .into_iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
        assert!(off.windows(2).any(|p| p == ["-o", "ForwardAgent=no"]));
        let inherit: Vec<String> = ssh_mux_exec_args(
            &session,
            control,
            exec_log,
            AgentForwardMode::InheritConfig,
            "/usr/bin/rcpd",
            &rcpd_args,
        )
        .into_iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
        assert!(
            inherit
                .windows(2)
                .any(|p| p == ["-E", "/tmp/ctrl/exec-0.log"]),
            "ssh_mux_exec_args must route local diagnostics via -E: {inherit:?}"
        );
        assert!(!inherit.iter().any(|arg| arg.starts_with("ForwardAgent=")));
        for expected in [
            "ControlMaster=no",
            "ControlPersist=no",
            "ForkAfterAuthentication=no",
            "ClearAllForwardings=yes",
            "ForwardX11=no",
            "StdinNull=no",
            "SessionType=default",
            "RemoteCommand=none",
            "PermitLocalCommand=no",
            "LogLevel=ERROR",
            "ProxyCommand=false",
        ] {
            assert!(
                inherit.windows(2).any(|p| p == ["-o", expected]),
                "ssh_mux_exec_args missing -o {expected}: {inherit:?}"
            );
        }
        assert_eq!(
            inherit.last().map(String::as_str),
            Some("'/usr/bin/rcpd' '--role' 'destination' '--timings=/tmp/with spaces/t'")
        );
        let forced: Vec<String> = ssh_mux_exec_args(
            &session,
            control,
            exec_log,
            AgentForwardMode::ForceOn,
            "/usr/bin/rcpd",
            &rcpd_args,
        )
        .into_iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
        assert!(forced.windows(2).any(|p| p == ["-o", "ForwardAgent=yes"]));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_child_process_drop_terminates_and_reaps_running_child() {
        let cleanup = RemoteCleanup::new().unwrap();
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.args(["-c", "exec sleep 30"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        let child = ManagedChildProcess::new(cmd.spawn().unwrap(), cleanup.clone());
        let pid = child.id().expect("spawned child must have a pid");
        let process = std::path::PathBuf::from(format!("/proc/{pid}"));
        let start_time = linux_process_start_time(&process)
            .expect("spawned child must expose a process identity");
        drop(child);
        cleanup.finish();
        assert!(
            wait_for_process_identity_to_disappear(&process, &start_time).await,
            "dropping ManagedChildProcess must kill and reap its child via RemoteCleanup"
        );
    }

    #[tokio::test]
    async fn tcp_listener_tunnel_target_ip_maps_unspecified_to_loopback() {
        let config = TcpConfig::default();
        let wildcard = create_tcp_control_listener(&config, None).await.unwrap();
        assert_eq!(
            get_tcp_listener_tunnel_target_ip(&wildcard).unwrap(),
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        );
        let explicit = create_tcp_control_listener(&config, Some("127.0.0.1"))
            .await
            .unwrap();
        assert_eq!(
            get_tcp_listener_tunnel_target_ip(&explicit).unwrap(),
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
        );
        if let Ok(v6_explicit) = create_tcp_control_listener(&config, Some("::1")).await {
            assert_eq!(
                get_tcp_listener_tunnel_target_ip(&v6_explicit).unwrap(),
                std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
            );
        }
        if let Ok(v6_wildcard) = create_tcp_control_listener(&config, Some("::")).await {
            assert_eq!(
                get_tcp_listener_tunnel_target_ip(&v6_wildcard).unwrap(),
                std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
            );
        }
    }

    #[test]
    fn ssh_master_launcher_resolves_configured_program_in_owned_shell_child() {
        let launcher = ssh_master_launcher_command(std::path::Path::new("/stalled/path/ssh"));
        let command = launcher.as_std();
        assert_eq!(command.get_program(), std::ffi::OsStr::new("/bin/sh"));
        let arguments = command.get_args().collect::<Vec<_>>();
        assert_eq!(
            arguments,
            [
                std::ffi::OsStr::new("-c"),
                std::ffi::OsStr::new("exec \"$@\""),
                std::ffi::OsStr::new("rcp-ssh-master"),
                std::ffi::OsStr::new("/stalled/path/ssh"),
            ]
        );
    }

    #[test]
    fn openssh_host_strips_only_ipv6_operand_brackets() {
        for (host, expected) in [
            ("[2001:db8::1]", "2001:db8::1"),
            ("[fe80::1%eth0]", "fe80::1%eth0"),
            ("host.example", "host.example"),
            ("[host.example]", "[host.example]"),
            ("[host:name]", "[host:name]"),
            ("[fe80::1%]", "[fe80::1%]"),
            ("[2001:db8::1", "[2001:db8::1"),
        ] {
            let session = SshSession {
                user: None,
                host: host.to_string(),
                port: None,
            };
            assert_eq!(session.openssh_host(), expected, "unexpected host: {host}");
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_remote_ssh_setup_passes_bare_ipv6_host_to_launcher() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let launcher = directory.path().join("ssh");
        let args_file = directory.path().join("args");
        std::fs::write(
            &launcher,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > {}\nsocket=\nwhile [ \"$#\" -gt 0 ]; do\n  if [ \"$1\" = -S ]; then\n    shift\n    socket=$1\n  fi\n  shift\ndone\n: > \"$socket\"\nexec sleep 30\n",
                shell_escape(args_file.to_str().unwrap()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::uncancelled(cleanup.clone());
        let managed = setup_ssh_session_with_program(
            &SshSession {
                user: Some("remote-user".to_string()),
                host: "[2001:db8::1]".to_string(),
                port: Some(2222),
            },
            &preparation,
            &launcher,
            BootstrapDeadline::new(DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT),
            SshConnectOptions {
                keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                agent_forward: AgentForwardMode::Off,
                host_key_policy: HostKeyPolicy::HonorConfig,
                hostname_override: None,
            },
        )
        .await
        .unwrap();

        let arguments = std::fs::read_to_string(&args_file).unwrap();
        let arguments = arguments.split_whitespace().collect::<Vec<_>>();
        assert_eq!(
            arguments.last().copied(),
            Some("2001:db8::1"),
            "the direct OpenSSH argv must not retain operand-syntax brackets: {arguments:?}"
        );
        assert!(
            arguments.windows(2).any(|pair| pair == ["-p", "2222"]),
            "the IPv6 normalization must retain the SSH port: {arguments:?}"
        );
        assert!(
            arguments
                .windows(2)
                .any(|pair| pair == ["-l", "remote-user"]),
            "the IPv6 normalization must retain the SSH user: {arguments:?}"
        );

        drop(managed);
        drop(preparation);
        cleanup.finish();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_remote_ssh_setup_deadline_terminates_its_launcher() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let launcher = directory.path().join("ssh");
        let pid_file = directory.path().join("pid");
        let args_file = directory.path().join("args");
        std::fs::write(
            &launcher,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" > {}\nprintf '%s\\n' \"$$\" > {}\nexec sleep 30\n",
                shell_escape(args_file.to_str().unwrap()),
                shell_escape(pid_file.to_str().unwrap()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();
        let session = SshSession::local();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::uncancelled(cleanup.clone());
        let mut setup = tokio::spawn(async move {
            setup_ssh_session_with_program(
                &session,
                &preparation,
                &launcher,
                BootstrapDeadline::new(std::time::Duration::from_millis(500)),
                SshConnectOptions {
                    keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::HonorConfig,
                    hostname_override: None,
                },
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while std::fs::read_to_string(&pid_file).map_or(true, |pid| pid.trim().is_empty()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fake SSH launcher must start");
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let process = std::path::PathBuf::from(format!("/proc/{}", pid.trim()));
        let start_time = linux_process_start_time(&process)
            .expect("fake SSH launcher must expose a process identity");
        let arguments = std::fs::read_to_string(&args_file).unwrap();
        let control_directory = ssh_control_directory_from_arguments(&arguments);
        assert!(control_directory.exists());
        let result = if let Ok(result) =
            tokio::time::timeout(std::time::Duration::from_secs(2), &mut setup).await
        {
            result.unwrap()
        } else {
            setup.abort();
            let _ = setup.await;
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid.trim()])
                .status();
            panic!("the configured SSH setup deadline was not honored");
        };
        let error = match result {
            Ok(_) => panic!("SSH setup without a control socket unexpectedly succeeded"),
            Err(error) => format!("{error:#}"),
        };
        assert!(
            error.contains("SSH session setup timed out after 500ms"),
            "configured deadline missing from SSH setup error: {error}"
        );
        cleanup.finish();
        if !wait_for_process_identity_to_disappear(&process, &start_time).await {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid.trim()])
                .status();
            panic!("timed-out SSH setup must reap its launcher");
        }
        assert!(
            !control_directory.exists(),
            "timed-out SSH setup must remove its private control directory"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_remote_managed_ssh_drop_terminates_master_without_a_runtime() {
        use std::os::unix::fs::PermissionsExt;

        let directory = std::env::temp_dir().join(format!(
            "rcp-managed-ssh-{}-{:016x}",
            std::process::id(),
            rand::random::<u64>()
        ));
        std::fs::create_dir(&directory).unwrap();
        let launcher = directory.join("ssh");
        let pid_file = directory.join("pid");
        let socket_file = directory.join("socket");
        std::fs::write(
            &launcher,
            format!(
                "#!/bin/sh\nsocket=\nwhile [ \"$#\" -gt 0 ]; do\n  if [ \"$1\" = -S ]; then\n    shift\n    socket=$1\n  fi\n  shift\ndone\nprintf '%s\\n' \"$$\" > {}\nprintf '%s\\n' \"$socket\" > {}\n: > \"$socket\"\nexec sleep 30\n",
                shell_escape(pid_file.to_str().unwrap()),
                shell_escape(socket_file.to_str().unwrap()),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o755)).unwrap();

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::uncancelled(cleanup.clone());
        let managed = runtime
            .block_on(setup_ssh_session_with_program(
                &SshSession::local(),
                &preparation,
                &launcher,
                BootstrapDeadline::new(DEFAULT_REMOTE_BOOTSTRAP_TIMEOUT),
                SshConnectOptions {
                    keepalive_sec: DEFAULT_REMOTE_KEEPALIVE_SEC,
                    agent_forward: AgentForwardMode::Off,
                    host_key_policy: HostKeyPolicy::HonorConfig,
                    hostname_override: None,
                },
            ))
            .unwrap();
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        let process = std::path::PathBuf::from(format!("/proc/{}", pid.trim()));
        assert!(process_is_running(&process));
        let control_path =
            std::path::PathBuf::from(std::fs::read_to_string(&socket_file).unwrap().trim());
        let control_directory = control_path.parent().unwrap().to_path_buf();
        assert!(control_directory.exists());
        runtime.shutdown_timeout(std::time::Duration::from_millis(100));

        drop(managed);
        drop(preparation);
        cleanup.finish();
        if process_is_running(&process) {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", pid.trim()])
                .status();
            panic!("dropping the managed session did not terminate its SSH master");
        }
        assert!(
            !control_directory.exists(),
            "off-runtime SSH cleanup must remove its private control directory"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(target_os = "linux")]
    fn process_is_running(process: &std::path::Path) -> bool {
        let Ok(status) = std::fs::read_to_string(process.join("status")) else {
            return false;
        };
        !status.lines().any(|line| line.starts_with("State:\tZ"))
    }

    #[cfg(target_os = "linux")]
    fn linux_process_start_time(process: &std::path::Path) -> Option<String> {
        let stat = std::fs::read_to_string(process.join("stat")).ok()?;
        let (_, fields) = stat.rsplit_once(") ")?;
        fields.split_whitespace().nth(19).map(str::to_string)
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_process_identity_to_disappear(
        process: &std::path::Path,
        start_time: &str,
    ) -> bool {
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while linux_process_start_time(process).as_deref() == Some(start_time) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    }

    #[cfg(target_os = "linux")]
    fn ssh_control_directory_from_arguments(arguments: &str) -> std::path::PathBuf {
        let mut arguments = arguments.split_whitespace();
        while let Some(argument) = arguments.next() {
            if argument == "-S" {
                let socket = arguments
                    .next()
                    .expect("SSH -S must be followed by its socket path");
                return std::path::Path::new(socket)
                    .parent()
                    .expect("SSH control socket must have a parent directory")
                    .to_path_buf();
            }
        }
        panic!("SSH launcher arguments are missing -S: {arguments:?}");
    }

    #[test]
    fn failed_rcpd_output_keeps_both_captured_streams() {
        assert_eq!(
            format_failed_rcpd_output(
                b"destination listener bind failed\n",
                "daemon detail\n",
                None
            ),
            Some("stdout: destination listener bind failed; stderr: daemon detail".to_string())
        );
        assert_eq!(
            format_failed_rcpd_output(
                b"",
                "daemon detail\n",
                Some("Cannot forward agent socket path")
            ),
            Some("stderr: daemon detail; ssh log: Cannot forward agent socket path".to_string())
        );
    }

    #[test]
    fn bounded_diagnostic_capture_retains_only_the_tail() {
        let mut output = b"012345".to_vec();
        assert!(retain_bounded_tail(&mut output, b"6789", 6));
        assert_eq!(output, b"456789");
        assert!(retain_bounded_tail(&mut output, b"abcdefgh", 6));
        assert_eq!(output, b"cdefgh");
    }

    #[tokio::test]
    async fn cancelling_output_drain_aborts_its_collector() {
        struct NotifyDrop(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for NotifyDrop {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let collector = tokio::spawn(async move {
            let _notify_drop = NotifyDrop(Some(dropped_tx));
            let _ = started_tx.send(());
            std::future::pending::<CapturedOutput>().await
        });
        started_rx.await.unwrap();
        let drain = tokio::spawn(finish_rcpd_output_drain(
            AbortOnDropTask::new(collector),
            "test",
        ));
        tokio::task::yield_now().await;

        drain.abort();
        let _ = drain.await;

        tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("cancelling output drain must abort its collector")
            .unwrap();
    }

    #[tokio::test]
    async fn daemon_output_is_forwarded_before_eof_and_capture_remains_bounded() {
        use tokio::io::AsyncWriteExt;

        let (mut writer, reader) = tokio::io::duplex(64);
        let (forwarded_tx, mut forwarded_rx) = tokio::sync::mpsc::unbounded_channel();
        let collector = tokio::spawn(drain_bounded_output_forwarding(reader, 8, move |chunk| {
            let _ = forwarded_tx.send(chunk.to_vec());
        }));
        writer.write_all(b"sentinel\n").await.unwrap();

        let forwarded =
            tokio::time::timeout(std::time::Duration::from_secs(1), forwarded_rx.recv())
                .await
                .expect("daemon output must be forwarded while its stream is open")
                .expect("daemon output collector must remain connected");

        assert_eq!(forwarded, b"sentinel\n");
        assert!(
            !collector.is_finished(),
            "forwarding output must not require EOF"
        );
        writer.write_all(b"0123456789").await.unwrap();
        drop(writer);
        let captured = collector.await.unwrap();
        assert_eq!(captured.bytes, b"23456789");
        assert!(captured.truncated);
    }

    #[test]
    fn daemon_output_forwarding_preserves_utf8_split_across_reads() {
        let mut chunks = Vec::new();
        {
            let mut forwarder = Utf8ChunkForwarder::new(|text| chunks.push(text.to_string()));
            let output = "prefix € suffix".as_bytes();
            forwarder.push(&output[..8]);
            forwarder.push(&output[8..9]);
            forwarder.push(&output[9..]);
            forwarder.finish();
        }

        assert_eq!(chunks.concat(), "prefix € suffix");
    }

    #[test]
    fn control_directory_selection_reaches_a_usable_home_fallback() {
        let home = tempfile::tempdir().unwrap();
        let missing = home.path().join("missing");
        assert_eq!(
            select_ssh_control_directory([missing.clone(), home.path().to_path_buf()]),
            Some(home.path().to_path_buf())
        );
        assert_eq!(select_ssh_control_directory([missing]), None);
    }

    #[test]
    fn control_directory_selection_stays_outside_a_local_operand_tree() {
        let local_operand = tempfile::tempdir().unwrap();
        let nested_temp = local_operand.path().join("tmp");
        std::fs::create_dir(&nested_temp).unwrap();
        let missing_system_temp = local_operand.path().join("missing-system-temp");

        assert_eq!(
            select_ssh_control_directory_from_environment(
                None,
                nested_temp,
                missing_system_temp,
                None,
                None,
                &[local_operand.path().to_path_buf()],
            ),
            None,
            "a usable directory inside a local operand is not an SSH artifact fallback"
        );
    }

    #[test]
    fn control_directory_selection_without_local_operands_accepts_an_absolute_candidate() {
        let temp = tempfile::tempdir().unwrap();

        assert_eq!(
            select_ssh_control_directory_from_environment(
                None,
                temp.path().to_path_buf(),
                temp.path().to_path_buf(),
                None,
                None,
                &[],
            ),
            Some(temp.path().to_path_buf()),
            "remote-to-remote copies have no local operand tree to exclude"
        );
    }

    #[test]
    fn control_directory_selection_accepts_an_ancestor_of_a_local_operand() {
        let candidate = tempfile::tempdir().unwrap();
        let local_operand = candidate.path().join("copy-source");
        std::fs::create_dir(&local_operand).unwrap();

        assert_eq!(
            select_ssh_control_directory_from_environment(
                None,
                candidate.path().to_path_buf(),
                candidate.path().to_path_buf(),
                None,
                None,
                &[local_operand],
            ),
            Some(candidate.path().to_path_buf()),
            "a private sibling in the candidate directory is outside the copied subtree"
        );
    }

    #[test]
    fn control_directory_selection_does_not_exclude_the_filesystem_root() {
        let temp = tempfile::tempdir().unwrap();

        assert_eq!(
            select_ssh_control_directory_from_environment(
                None,
                temp.path().to_path_buf(),
                temp.path().to_path_buf(),
                None,
                None,
                &[std::path::PathBuf::from("/")],
            ),
            Some(temp.path().to_path_buf()),
            "the root operand cannot exclude every absolute socket candidate"
        );
    }

    #[cfg(unix)]
    #[test]
    fn control_directory_selection_resolves_aliases_into_a_local_operand_tree() {
        use std::os::unix::fs::symlink;

        let local_operand = tempfile::tempdir().unwrap();
        let nested_temp = local_operand.path().join("tmp");
        std::fs::create_dir(&nested_temp).unwrap();
        let aliases = tempfile::tempdir().unwrap();
        let nested_alias = aliases.path().join("tmp-alias");
        symlink(&nested_temp, &nested_alias).unwrap();
        let missing_system_temp = aliases.path().join("missing-system-temp");

        assert_eq!(
            select_ssh_control_directory_from_environment(
                None,
                nested_alias,
                missing_system_temp,
                None,
                None,
                &[local_operand.path().to_path_buf()],
            ),
            None,
            "a path alias into a local operand is not an SSH artifact fallback"
        );
    }

    #[test]
    fn tcp_config_effective_connections_meet_finite_file_ceiling() {
        let configured = nonzero(8);
        for (files_in_flight, expected) in [(3, 3), (8, 8), (12, 8)] {
            assert_eq!(
                effective_max_connections(
                    common::ConcurrencyLimit::Limited(nonzero(files_in_flight)),
                    configured,
                ),
                nonzero(expected),
            );
        }
    }

    #[test]
    fn tcp_config_effective_connections_keep_configured_ceiling_when_files_are_unlimited() {
        assert_eq!(
            effective_max_connections(common::ConcurrencyLimit::Unlimited, nonzero(8)),
            nonzero(8),
        );
    }

    #[test]
    fn remote_concurrency_pending_capacity_uses_connections_and_multiplier() {
        let concurrency =
            resolve_remote_concurrency(common::ConcurrencyLimit::Unlimited, nonzero(3), nonzero(4))
                .unwrap();
        assert_eq!(concurrency.max_pending_files().get(), 12);
    }

    #[test]
    fn remote_concurrency_pending_capacity_rejects_overflow() {
        let valid_streams = tokio::sync::Semaphore::MAX_PERMITS;
        let overflowing_multiplier = usize::MAX / valid_streams + 1;
        let error = resolve_remote_concurrency(
            common::ConcurrencyLimit::Unlimited,
            nonzero(valid_streams),
            nonzero(overflowing_multiplier),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("pending file capacity overflow"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn remote_concurrency_rejects_stream_limit_before_pending_overflow() {
        let error = resolve_remote_concurrency(
            common::ConcurrencyLimit::Unlimited,
            nonzero(tokio::sync::Semaphore::MAX_PERMITS + 1),
            nonzero(usize::MAX),
        )
        .unwrap_err();

        assert!(
            error.to_string().contains("effective stream capacity"),
            "unexpected capacity error: {error:#}"
        );
    }

    struct MockDiscoverySession {
        test_responses: HashMap<String, bool>,
        path_response: Option<String>,
        home_response: Result<Option<String>, String>,
        calls: Mutex<Vec<String>>,
    }

    impl Default for MockDiscoverySession {
        fn default() -> Self {
            Self {
                test_responses: HashMap::new(),
                path_response: None,
                home_response: Ok(None),
                calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl MockDiscoverySession {
        fn new() -> Self {
            Self::default()
        }

        fn with_home(mut self, home: Option<&str>) -> Self {
            self.home_response = Ok(home.map(str::to_string));
            self
        }
        fn with_home_error(mut self, error: &str) -> Self {
            self.home_response = Err(error.to_string());
            self
        }
        fn with_path(mut self, path: Option<&str>) -> Self {
            self.path_response = path.map(std::string::ToString::to_string);
            self
        }
        fn set_test_response(&mut self, path: &str, exists: bool) {
            self.test_responses.insert(path.to_string(), exists);
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl DiscoverySession for MockDiscoverySession {
        fn test_executable<'a>(
            &'a self,
            path: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<bool>> + Send + 'a>>
        {
            self.calls.lock().unwrap().push(format!("test:{path}"));
            let exists = self.test_responses.get(path).copied().unwrap_or(false);
            Box::pin(async move { Ok(exists) })
        }
        fn find_in_path<'a>(
            &'a self,
            binary: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'a>,
        > {
            self.calls.lock().unwrap().push(format!("path:{binary}"));
            let result = self.path_response.clone();
            Box::pin(async move { Ok(result) })
        }
        fn remote_home<'a>(
            &'a self,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = anyhow::Result<Option<String>>> + Send + 'a>,
        > {
            self.calls.lock().unwrap().push("home".to_string());
            let result = self.home_response.clone();
            Box::pin(async move {
                match result {
                    Ok(home) => Ok(home),
                    Err(e) => Err(anyhow::anyhow!(e)),
                }
            })
        }
    }

    struct BlockingDrop {
        started: Option<std::sync::mpsc::Sender<()>>,
        release: std::sync::Arc<(Mutex<bool>, Condvar)>,
        finished: Option<std::sync::mpsc::Sender<()>>,
    }

    impl Drop for BlockingDrop {
        fn drop(&mut self) {
            let _ = self.started.take().unwrap().send(());
            let (released, release_changed) = &*self.release;
            let mut released = released.lock().unwrap();
            while !*released {
                released = release_changed.wait(released).unwrap();
            }
            let _ = self.finished.take().unwrap().send(());
        }
    }

    struct BlockingDropRelease(std::sync::Arc<(Mutex<bool>, Condvar)>);

    impl BlockingDropRelease {
        fn release(&self) {
            let (released, release_changed) = &*self.0;
            *released.lock().unwrap() = true;
            release_changed.notify_all();
        }
    }

    impl Drop for BlockingDropRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[test]
    fn deferred_drop_is_nonblocking_without_a_tokio_runtime() {
        let cleanup = RemoteCleanup::new().unwrap();
        let watchdog = std::time::Duration::from_secs(1);
        let (drop_started, wait_for_drop) = std::sync::mpsc::channel();
        let (drop_finished, wait_for_drop_finish) = std::sync::mpsc::channel();
        let (drop_returned, wait_for_return) = std::sync::mpsc::channel();
        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let release_guard = BlockingDropRelease(release.clone());
        let blocking_drop = BlockingDrop {
            started: Some(drop_started),
            release,
            finished: Some(drop_finished),
        };
        let cleanup_for_drop = cleanup.clone();

        let coordinator = std::thread::spawn(move || {
            cleanup_for_drop.defer_drop(blocking_drop, "rcp-test-cleanup");
            drop_returned.send(()).unwrap();
        });
        wait_for_drop
            .recv_timeout(watchdog)
            .expect("deferred destructor must start");
        let returned_before_destructor = wait_for_return.recv_timeout(watchdog).is_ok();
        release_guard.release();
        coordinator.join().unwrap();
        wait_for_drop_finish
            .recv_timeout(watchdog)
            .expect("deferred destructor must finish after release");

        assert!(
            returned_before_destructor,
            "dropping the owner must not wait for its blocking destructor"
        );
        cleanup.finish();
    }

    #[test]
    fn cleanup_construction_failure_accepts_no_work() {
        let error = RemoteCleanup::try_new_with(|_| {
            Err(std::io::Error::other("cleanup supervisor unavailable"))
        })
        .expect_err("a scope without its supervisor must not be created");

        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        assert_eq!(error.to_string(), "cleanup supervisor unavailable");
    }

    #[test]
    fn stopped_supervisor_never_runs_cleanup_on_the_submitter() {
        let (supervisor_stopped_tx, supervisor_stopped_rx) = std::sync::mpsc::channel();
        let cleanup = RemoteCleanup::try_new_with(move |_operation| {
            std::thread::Builder::new()
                .name("rcp-test-stopped-cleanup-supervisor".to_string())
                .spawn(move || {
                    supervisor_stopped_tx.send(()).unwrap();
                })
        })
        .unwrap();
        supervisor_stopped_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("test supervisor must stop before submission");
        let stopped_deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
        while !cleanup
            .state
            .supervisor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .is_some_and(std::thread::JoinHandle::is_finished)
        {
            assert!(
                std::time::Instant::now() < stopped_deadline,
                "test supervisor did not finish after reporting shutdown"
            );
            std::thread::yield_now();
        }
        let submitter = std::thread::current().id();
        let (executed_tx, executed_rx) = std::sync::mpsc::channel();

        cleanup.defer_bounded("rcp-test-supervisor-fallback", move |_budget| {
            executed_tx.send(std::thread::current().id()).unwrap();
        });

        let executor = executed_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("fallback cleanup must execute");
        assert_ne!(
            executor, submitter,
            "a stopped supervisor must not move blocking cleanup onto its submitter"
        );
        cleanup.finish();
    }

    #[test]
    fn cleanup_grace_also_retires_the_supervisor() {
        let cleanup = RemoteCleanup::new().unwrap();
        let state = cleanup.state.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let worker_release = release.clone();
        cleanup
            .submit_disposable("rcp-test-blocked-cleanup", move || {
                started_tx.send(()).unwrap();
                let (released, release_changed) = &*worker_release;
                let mut released = released.lock().unwrap();
                while !*released {
                    released = release_changed.wait(released).unwrap();
                }
            })
            .unwrap();
        started_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("cleanup worker must start");

        let supervisor_joined = cleanup.finish_with_grace(std::time::Duration::from_millis(250));

        assert!(
            state
                .supervisor
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_none(),
            "the supervisor handle must leave shared state within the same cleanup grace"
        );
        assert!(
            supervisor_joined,
            "the cleanup supervisor itself must be joined within the shared cleanup grace"
        );
        let (released, release_changed) = &*release;
        *released.lock().unwrap() = true;
        release_changed.notify_all();
    }

    #[test]
    fn cleanup_grace_never_joins_a_still_running_supervisor() {
        let (operation_finished_tx, operation_finished_rx) = std::sync::mpsc::channel();
        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let supervisor_release = release.clone();
        let cleanup = RemoteCleanup::try_new_with(move |operation| {
            std::thread::Builder::new()
                .name("rcp-test-blocked-supervisor-exit".to_string())
                .spawn(move || {
                    operation();
                    operation_finished_tx.send(()).unwrap();
                    let (released, release_changed) = &*supervisor_release;
                    let mut released = released.lock().unwrap();
                    while !*released {
                        released = release_changed.wait(released).unwrap();
                    }
                })
        })
        .unwrap();

        let supervisor_joined = cleanup.finish_with_grace(std::time::Duration::from_millis(20));

        operation_finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the supervisor operation must finish before the wrapper remains blocked");
        assert!(
            !supervisor_joined,
            "a supervisor wrapper still running after the deadline must be detached"
        );
        let (released, release_changed) = &*release;
        *released.lock().unwrap() = true;
        release_changed.notify_all();
    }

    #[test]
    fn cleanup_finish_deadline_shortens_an_active_job_budget() {
        let cleanup = RemoteCleanup::new().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        cleanup.defer_bounded("rcp-test-shared-cleanup-deadline", move |budget| {
            started_tx.send(()).unwrap();
            let started = std::time::Instant::now();
            let exited = poll_process_exit_until_deadline(&budget, || Ok(false)).unwrap();
            finished_tx.send((exited, started.elapsed())).unwrap();
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("bounded cleanup must start before publishing the finish deadline");

        cleanup.finish_with_grace(std::time::Duration::from_millis(20));

        let (exited, elapsed) = finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the shared finish deadline must wake and stop the cleanup worker");
        assert!(!exited, "a process that never exited must remain unreaped");
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "the per-job cleanup deadline ignored the shorter shared finish deadline"
        );
    }

    #[test]
    fn cleanup_submitted_after_finish_gets_a_fresh_job_budget() {
        let cleanup = RemoteCleanup::new().unwrap();
        let later_owner = cleanup.clone();

        cleanup.finish_with_grace(std::time::Duration::from_millis(20));

        let (waited_tx, waited_rx) = std::sync::mpsc::channel();
        later_owner.defer_bounded("rcp-test-late-cleanup-budget", move |budget| {
            waited_tx.send(budget.wait_for_next_poll()).unwrap();
        });
        assert!(
            waited_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .expect("cleanup submitted by a remaining owner must run"),
            "an earlier owner's expired finish deadline must not poison a later cleanup job"
        );
        later_owner.finish();
    }

    #[test]
    fn process_polling_stops_at_its_cleanup_budget() {
        let cleanup = RemoteCleanup::new().unwrap();
        let budget =
            CleanupBudget::for_job(cleanup.state.clone(), std::time::Duration::from_millis(20));
        let polls = std::sync::atomic::AtomicUsize::new(0);
        let started = std::time::Instant::now();

        let reaped = poll_process_exit_until_deadline(&budget, || {
            polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(false)
        })
        .unwrap();

        assert!(
            !reaped,
            "a process still running at the deadline is unreaped"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "cleanup process polling exceeded its mandatory budget"
        );
        assert!(polls.load(std::sync::atomic::Ordering::Relaxed) >= 1);
        cleanup.finish();
    }

    #[test]
    fn dropping_last_cleanup_owner_still_drains_queued_work() {
        let start_supervisor = std::sync::Arc::new(std::sync::Barrier::new(2));
        let supervisor_gate = start_supervisor.clone();
        let cleanup = RemoteCleanup::try_new_with(move |operation| {
            std::thread::Builder::new()
                .name("rcp-test-gated-cleanup-supervisor".to_string())
                .spawn(move || {
                    supervisor_gate.wait();
                    operation();
                })
        })
        .unwrap();
        let (executed_tx, executed_rx) = std::sync::mpsc::channel();
        cleanup.defer_bounded("rcp-test-drop-cleanup", move |_budget| {
            executed_tx.send(()).unwrap();
        });

        drop(cleanup);
        start_supervisor.wait();

        executed_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the supervisor must retain queued cleanup after its final owner drops");
    }

    #[test]
    fn ssh_control_directory_waits_for_master_exit() {
        let root = tempfile::tempdir().unwrap();
        let control_directory = root.path().join("control");
        std::fs::create_dir(&control_directory).unwrap();
        let cleanup = RemoteCleanup::new().unwrap();
        let budget = CleanupBudget::for_job(cleanup.state.clone(), REMOTE_CLEANUP_GRACE);
        let (polled_tx, polled_rx) = std::sync::mpsc::channel();
        let (exit_tx, exit_rx) = std::sync::mpsc::channel();
        let worker_control_directory = control_directory.clone();
        let worker = std::thread::spawn(move || {
            reap_process_and_control_directory(
                &budget,
                Some(&worker_control_directory),
                move || {
                    polled_tx.send(()).unwrap();
                    exit_rx.recv().unwrap();
                    Ok(true)
                },
            );
        });

        polled_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("the reaper must inspect the process before changing the directory");
        assert!(
            control_directory.exists(),
            "the control directory must outlive a still-running SSH master"
        );

        exit_tx.send(()).unwrap();
        worker.join().unwrap();
        assert!(
            !control_directory.exists(),
            "the control directory must be removed after the SSH master exits"
        );
        cleanup.finish();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ssh_control_directory_survives_reap_budget_expiry() {
        let root = tempfile::tempdir().unwrap();
        let control_directory = root.path().join("control");
        std::fs::create_dir(&control_directory).unwrap();
        let mut command = tokio::process::Command::new("sh");
        // exec prevents a descendant from retaining nextest's output pipes after the launcher dies
        command.args(["-c", "exec sleep 2"]).kill_on_drop(true);
        let launcher = command.spawn().unwrap();
        let reaper = SshMasterReaper {
            launcher: Some(ReapableChild::Tokio(launcher)),
            control_directory: Some(control_directory.clone()),
        };
        let cleanup = RemoteCleanup::new().unwrap();
        let budget =
            CleanupBudget::for_job(cleanup.state.clone(), std::time::Duration::from_millis(20));

        reaper.reap(&budget);

        assert!(
            control_directory.exists(),
            "an unconfirmed process exit must not remove its live control directory"
        );
        cleanup.finish();
    }

    #[test]
    fn cleanup_scope_drains_nested_cleanup_in_its_parent_worker() {
        struct EnqueueSshCleanup {
            cleanup: RemoteCleanup,
            control_directory: std::path::PathBuf,
        }

        impl Drop for EnqueueSshCleanup {
            fn drop(&mut self) {
                let reaper = SshMasterReaper {
                    launcher: None,
                    control_directory: Some(self.control_directory.clone()),
                };
                self.cleanup
                    .defer_bounded("rcp-test-nested-ssh-cleanup", move |budget| {
                        reaper.reap(&budget);
                    });
            }
        }

        let cleanup = RemoteCleanup::new().unwrap();
        let root = tempfile::tempdir().unwrap();
        let control_directory = root.path().join("control");
        std::fs::create_dir(&control_directory).unwrap();

        cleanup.defer_drop(
            EnqueueSshCleanup {
                cleanup: cleanup.clone(),
                control_directory: control_directory.clone(),
            },
            "rcp-test-nested-cleanup",
        );
        cleanup.finish();

        assert!(
            !control_directory.exists(),
            "the scope must finish nested SSH cleanup before its parent worker completes"
        );
    }

    #[test]
    fn cleanup_scopes_do_not_drain_each_others_workers() {
        fn blocked_cleanup(
            cleanup: &RemoteCleanup,
        ) -> (
            std::sync::mpsc::Receiver<()>,
            std::sync::Arc<(Mutex<bool>, Condvar)>,
        ) {
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
            let worker_release = release.clone();
            cleanup
                .submit_disposable("rcp-test-isolated-cleanup", move || {
                    started_tx.send(()).unwrap();
                    let (released, release_changed) = &*worker_release;
                    let mut released = released.lock().unwrap();
                    while !*released {
                        released = release_changed.wait(released).unwrap();
                    }
                })
                .unwrap();
            (started_rx, release)
        }

        let cleanup_a = RemoteCleanup::new().unwrap();
        let cleanup_b = RemoteCleanup::new().unwrap();
        let (started_a, release_a) = blocked_cleanup(&cleanup_a);
        let (started_b, release_b) = blocked_cleanup(&cleanup_b);
        started_a
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();
        started_b
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap();

        let (finished_a_tx, finished_a_rx) = std::sync::mpsc::channel();
        let finish_a = std::thread::spawn(move || {
            cleanup_a.finish();
            finished_a_tx.send(()).unwrap();
        });
        let (released, release_changed) = &*release_a;
        *released.lock().unwrap() = true;
        release_changed.notify_all();
        finished_a_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("finishing one scope must not wait for another scope's worker");
        finish_a.join().unwrap();

        let (released, release_changed) = &*release_b;
        *released.lock().unwrap() = true;
        release_changed.notify_all();
        cleanup_b.finish();
    }

    #[test]
    fn cleanup_finish_waits_for_work_queued_by_a_last_owner() {
        let cleanup = RemoteCleanup::new().unwrap();
        let last_owner = cleanup.clone();
        let (finish_started_tx, finish_started_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let finisher = std::thread::spawn(move || {
            finish_started_tx.send(()).unwrap();
            cleanup.finish();
            finished_tx.send(()).unwrap();
        });
        finish_started_rx.recv().unwrap();
        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_millis(100))
                .is_err(),
            "cleanup scope finished while another owner was still live"
        );

        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let release_guard = BlockingDropRelease(release.clone());
        let worker_release = release;
        let (job_started_tx, job_started_rx) = std::sync::mpsc::channel();
        last_owner
            .submit_disposable("rcp-test-last-owner-cleanup", move || {
                job_started_tx.send(()).unwrap();
                let (released, release_changed) = &*worker_release;
                let mut released = released.lock().unwrap();
                while !*released {
                    released = release_changed.wait(released).unwrap();
                }
            })
            .unwrap();
        job_started_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("last-owner cleanup must start");
        drop(last_owner);
        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_millis(100))
                .is_err(),
            "cleanup scope finished before the last owner's worker"
        );

        release_guard.release();
        finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("cleanup scope must finish after the last owner's worker");
        finisher.join().unwrap();
    }

    #[test]
    fn panicking_cleanup_worker_still_completes_its_scope() {
        let cleanup = RemoteCleanup::new().unwrap();
        let state = cleanup.state.clone();
        cleanup
            .submit_disposable("rcp-test-panicking-cleanup", || panic!("cleanup panic"))
            .unwrap();

        cleanup.finish_with_grace(REMOTE_CLEANUP_GRACE);

        let workers = state
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(workers.pending, 0);
        assert!(workers.threads.is_empty());
    }

    #[tokio::test]
    async fn ssh_socket_readiness_reuses_one_worker() {
        let cleanup = RemoteCleanup::new().unwrap();
        let thread_ids = std::sync::Arc::new(Mutex::new(Vec::new()));
        let observed_ids = thread_ids.clone();
        let mut probes = 0;
        wait_for_ssh_control_socket(&cleanup, move || {
            observed_ids
                .lock()
                .unwrap()
                .push(std::thread::current().id());
            probes += 1;
            Ok(probes == 4)
        })
        .await
        .unwrap();
        cleanup.finish();

        let thread_ids = thread_ids.lock().unwrap();
        assert_eq!(thread_ids.len(), 4);
        assert!(
            thread_ids
                .iter()
                .all(|thread_id| *thread_id == thread_ids[0])
        );
    }

    #[tokio::test]
    async fn cleanup_barrier_joins_an_abandoned_disposable_worker() {
        let cleanup = RemoteCleanup::new().unwrap();
        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let worker_release = release.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let operation = tokio::spawn(run_disposable_blocking(
            cleanup.clone(),
            "rcp-test-disposable-cleanup",
            move || {
                let _ = started_tx.send(());
                let (released, release_changed) = &*worker_release;
                let mut released = released.lock().unwrap();
                while !*released {
                    released = release_changed.wait(released).unwrap();
                }
                anyhow::Ok(())
            },
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), started_rx)
            .await
            .expect("disposable worker must start before the timeout")
            .expect("disposable worker must report that it started");
        operation.abort();
        let _ = operation.await;

        let (barrier_started_tx, barrier_started_rx) = std::sync::mpsc::channel();
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let barrier = std::thread::spawn(move || {
            barrier_started_tx.send(()).unwrap();
            cleanup.finish();
            finished_tx.send(()).unwrap();
        });
        barrier_started_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("cleanup barrier thread must start");
        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_millis(100))
                .is_err(),
            "cleanup barrier returned while its abandoned filesystem worker was still running"
        );
        let (released, release_changed) = &*release;
        *released.lock().unwrap() = true;
        release_changed.notify_all();
        finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("cleanup barrier must return after its disposable worker exits");
        barrier.join().unwrap();
    }

    #[test]
    fn paired_preparation_returns_error_while_successful_peer_drop_is_blocked() {
        let watchdog = std::time::Duration::from_secs(5);
        let (drop_started, wait_for_drop) = std::sync::mpsc::channel();
        let (drop_finished, wait_for_drop_finish) = std::sync::mpsc::channel();
        let release = std::sync::Arc::new((Mutex::new(false), Condvar::new()));
        let release_guard = BlockingDropRelease(release.clone());
        let successful_peer = BlockingDrop {
            started: Some(drop_started),
            release,
            finished: Some(drop_finished),
        };
        let (success_ready, wait_for_success) = tokio::sync::oneshot::channel();
        let (result_ready, wait_for_result) = std::sync::mpsc::channel();

        let coordinator = std::thread::spawn(move || {
            let cleanup = RemoteCleanup::new().unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime.block_on(join_remote_preparations(
                &cleanup,
                async move |_preparation| {
                    success_ready.send(()).unwrap();
                    anyhow::Ok(successful_peer)
                },
                async move |_preparation| {
                    wait_for_success.await.unwrap();
                    Err::<(), _>(anyhow::anyhow!("destination preparation failed"))
                },
            ));
            let _ = result_ready.send(result);
            runtime.shutdown_timeout(watchdog);
            cleanup.finish();
        });

        let drop_started_result = wait_for_drop.recv_timeout(watchdog);
        let result_before_release = wait_for_result.recv_timeout(watchdog);
        let returned_while_drop_blocked = result_before_release.is_ok();
        release_guard.release();
        let drop_finished_result = wait_for_drop_finish.recv_timeout(watchdog);
        let coordinator_result = match result_before_release {
            Ok(result) => Some(result),
            Err(_) => wait_for_result.recv_timeout(watchdog).ok(),
        };
        let coordinator_joined = coordinator.join();

        assert!(
            drop_started_result.is_ok(),
            "successful peer disposal must start before the watchdog"
        );
        assert!(
            drop_finished_result.is_ok(),
            "successful peer disposal must finish after release"
        );
        assert!(
            coordinator_joined.is_ok(),
            "coordinator thread must finish after disposal is released"
        );
        assert!(
            returned_while_drop_blocked,
            "the intrinsic endpoint error must return without synchronously waiting for successful peer Drop"
        );
        let Err(error) = coordinator_result.expect("coordinator must return a result") else {
            panic!("paired preparation unexpectedly succeeded");
        };
        assert_eq!(error.to_string(), "destination preparation failed");
    }

    #[tokio::test]
    async fn cancelled_transaction_reaps_a_cooperative_owner() {
        struct ActiveOwner {
            active: std::sync::Arc<std::sync::atomic::AtomicBool>,
            dropped: Option<tokio::sync::oneshot::Sender<()>>,
        }

        impl Drop for ActiveOwner {
            fn drop(&mut self) {
                self.active
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                if let Some(dropped) = self.dropped.take() {
                    let _ = dropped.send(());
                }
            }
        }

        let cancellation = tokio_util::sync::CancellationToken::new();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::new(cancellation.clone(), cleanup.clone());
        let active = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let active_in_owner = active.clone();
        let (started, owner_started) = tokio::sync::oneshot::channel();
        let (dropped, owner_dropped) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            active_in_owner.store(true, std::sync::atomic::Ordering::SeqCst);
            let _active_owner = ActiveOwner {
                active: active_in_owner,
                dropped: Some(dropped),
            };
            started.send(()).unwrap();
            std::future::pending::<anyhow::Result<()>>().await
        });
        owner_started.await.unwrap();
        cancellation.cancel();

        let error = preparation
            .run_cancellation_owned_transaction(
                owner,
                std::time::Duration::from_millis(20),
                "test owned transaction",
            )
            .await
            .expect_err("a pending owned transaction must observe cancellation");

        assert!(
            format!("{error:#}")
                .contains("rcpd preparation cancelled because peer preparation failed"),
            "peer cancellation missing from owned-transaction error: {error:#}"
        );
        tokio::time::timeout(std::time::Duration::from_secs(1), owner_dropped)
            .await
            .expect("the cleanup funnel must reap a cooperative cancelled owner")
            .unwrap();
        assert!(
            !active.load(std::sync::atomic::Ordering::SeqCst),
            "the cleanup funnel must drop the transaction owner"
        );
        drop(preparation);
        cleanup.finish();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_transaction_returns_after_grace_for_an_uncooperative_owner() {
        let cancellation = tokio_util::sync::CancellationToken::new();
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::new(cancellation.clone(), cleanup.clone());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let owner = tokio::spawn(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            anyhow::Ok(())
        });
        started_rx.await.unwrap();
        cancellation.cancel();

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            preparation.run_cancellation_owned_transaction(
                owner,
                std::time::Duration::from_millis(20),
                "test uncooperative transaction",
            ),
        )
        .await;
        release_tx.send(()).unwrap();

        let error = result
            .expect("cancellation must not await an uncooperative owner after its grace")
            .expect_err("the cancelled transaction must fail");
        assert!(error.downcast_ref::<PeerPreparationCancelled>().is_some());
        drop(preparation);
        cleanup.finish();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bootstrap_deadline_reaps_a_raced_result_off_the_runtime_worker() {
        #[derive(Debug)]
        struct DropThreadReporter(Option<tokio::sync::oneshot::Sender<String>>);

        impl Drop for DropThreadReporter {
            fn drop(&mut self) {
                if let Some(dropped) = self.0.take() {
                    let thread_name = std::thread::current()
                        .name()
                        .unwrap_or("unnamed")
                        .to_string();
                    let _ = dropped.send(thread_name);
                }
            }
        }

        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::uncancelled(cleanup.clone());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            anyhow::Ok(DropThreadReporter(Some(dropped_tx)))
        });
        started_rx.await.unwrap();

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            preparation.run_abortable_with_deadline(
                owner,
                "test uncooperative bootstrap",
                BootstrapDeadline::new(std::time::Duration::from_millis(20)),
            ),
        )
        .await;
        release_tx.send(()).unwrap();

        let error = result
            .expect("a bootstrap deadline must not await an uncooperative owner")
            .expect_err("the expired bootstrap operation must fail");
        assert!(
            format!("{error:#}").contains("test uncooperative bootstrap timed out"),
            "bootstrap timeout missing from error: {error:#}"
        );
        let drop_thread = tokio::time::timeout(std::time::Duration::from_secs(1), dropped_rx)
            .await
            .expect("the cleanup funnel must retain and dispose the raced owner result")
            .unwrap();
        assert_eq!(drop_thread, "rcp-owned-task-reap");
        drop(preparation);
        cleanup.finish();
    }

    #[tokio::test]
    async fn owned_transaction_error_propagates_without_cancellation_grace() {
        let cleanup = RemoteCleanup::new().unwrap();
        let preparation = PreparationContext::uncancelled(cleanup.clone());
        let owner = tokio::spawn(async { Err::<(), _>(anyhow::anyhow!("owned failure")) });
        let started = std::time::Instant::now();

        let error = preparation
            .run_cancellation_owned_transaction(
                owner,
                std::time::Duration::from_secs(1),
                "test failing transaction",
            )
            .await
            .expect_err("the owner failure must propagate");

        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "a completed owner failure must not enter deadline grace"
        );
        assert!(
            format!("{error:#}").contains("owned failure"),
            "owner error missing from chain: {error:#}"
        );
        drop(preparation);
        cleanup.finish();
    }

    #[tokio::test]
    async fn discover_rcpd_prefers_explicit_path() {
        let mut session = MockDiscoverySession::new();
        session.set_test_response("/opt/rcpd", true);
        let path = discover_rcpd_path_internal(&session, Some("/opt/rcpd"), None)
            .await
            .expect("should return explicit path");
        assert_eq!(path, "/opt/rcpd");
        assert_eq!(session.calls(), vec!["test:/opt/rcpd"]);
    }

    #[tokio::test]
    async fn discover_rcpd_explicit_path_errors_without_fallbacks() {
        let session = MockDiscoverySession::new();
        let err = discover_rcpd_path_internal(&session, Some("/missing/rcpd"), None)
            .await
            .expect_err("should fail when explicit path is missing");
        assert!(
            err.to_string()
                .contains("rcpd binary not found or not executable"),
            "unexpected error: {err}"
        );
        assert_eq!(session.calls(), vec!["test:/missing/rcpd"]);
    }

    #[tokio::test]
    async fn discover_rcpd_uses_same_dir_first() {
        let mut session = MockDiscoverySession::new();
        session.set_test_response("/custom/bin/rcpd", true);
        let path =
            discover_rcpd_path_internal(&session, None, Some(PathBuf::from("/custom/bin/rcp")))
                .await
                .expect("should find in same directory");
        assert_eq!(path, "/custom/bin/rcpd");
        assert_eq!(session.calls(), vec!["test:/custom/bin/rcpd"]);
    }

    #[tokio::test]
    async fn discover_rcpd_falls_back_to_path_after_same_dir() {
        let mut session = MockDiscoverySession::new().with_path(Some("/usr/bin/rcpd"));
        session.set_test_response("/custom/bin/rcpd", false);
        let path =
            discover_rcpd_path_internal(&session, None, Some(PathBuf::from("/custom/bin/rcp")))
                .await
                .expect("should find in PATH after same dir miss");
        assert_eq!(path, "/usr/bin/rcpd");
        assert_eq!(session.calls(), vec!["test:/custom/bin/rcpd", "path:rcpd"]);
    }

    #[cfg(unix)]
    #[test]
    fn remote_path_discovery_script_does_not_require_external_which() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let candidate = directory.path().join("rcpd");
        std::fs::write(&candidate, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o755)).unwrap();
        let output = std::process::Command::new("/bin/sh")
            .args([
                "-c",
                RCPD_PATH_DISCOVERY_SCRIPT,
                "rcp-path-discovery",
                "rcpd",
            ])
            .env("PATH", directory.path())
            .output()
            .unwrap();

        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            candidate.to_str().unwrap()
        );
    }

    #[tokio::test]
    async fn discover_rcpd_uses_cache_last() {
        let mut session = MockDiscoverySession::new()
            .with_home(Some("/home/rcp"))
            .with_path(None);
        session.set_test_response("/custom/bin/rcpd", false);
        let local_version = crate::version::ProtocolVersion::current();
        let cache_path = format!(
            "/home/rcp/.cache/rcp/bin/rcpd-{}",
            local_version.cache_tag()
        );
        session.set_test_response(&cache_path, true);
        let path =
            discover_rcpd_path_internal(&session, None, Some(PathBuf::from("/custom/bin/rcp")))
                .await
                .expect("should fall back to cache");
        assert_eq!(path, cache_path);
        assert_eq!(
            session.calls(),
            vec![
                "test:/custom/bin/rcpd".to_string(),
                "path:rcpd".to_string(),
                "home".to_string(),
                format!("test:{cache_path}")
            ]
        );
    }

    #[tokio::test]
    async fn discover_rcpd_reports_home_missing_in_error() {
        let mut session = MockDiscoverySession::new().with_path(None);
        session.set_test_response("/custom/bin/rcpd", false);
        let err =
            discover_rcpd_path_internal(&session, None, Some(PathBuf::from("/custom/bin/rcp")))
                .await
                .expect_err("should fail when nothing is found");
        let msg = err.to_string();
        assert!(
            msg.contains("Deployed cache: (skipped, HOME not set)"),
            "expected searched list to mention skipped cache, got: {msg}"
        );
        assert_eq!(
            session.calls(),
            vec!["test:/custom/bin/rcpd", "path:rcpd", "home"]
        );
    }

    #[tokio::test]
    async fn discover_rcpd_propagates_home_lookup_failure() {
        let mut session = MockDiscoverySession::new()
            .with_path(None)
            .with_home_error("sentinel HOME lookup timeout");
        session.set_test_response("/custom/bin/rcpd", false);

        let error =
            discover_rcpd_path_internal(&session, None, Some(PathBuf::from("/custom/bin/rcp")))
                .await
                .expect_err("a failed HOME probe must not look like an absent HOME");

        assert!(
            format!("{error:#}").contains("sentinel HOME lookup timeout"),
            "HOME lookup failure missing from discovery error: {error:#}"
        );
        assert_eq!(
            session.calls(),
            vec!["test:/custom/bin/rcpd", "path:rcpd", "home"]
        );
    }

    /// Verify that `tokio_unstable` is enabled.
    ///
    /// This test ensures that the `tokio_unstable` cfg flag is properly set, which is required
    /// for `console-subscriber` (used in `common/src/lib.rs`) to function correctly.
    ///
    /// The `compile_error!` at the top of this file prevents compilation without `tokio_unstable`,
    /// but this test provides additional verification that the cfg flag is properly configured
    /// and catches cases where someone might remove the `compile_error!` macro.
    #[test]
    fn test_tokio_unstable_enabled() {
        // compile-time check: this will cause a test failure if tokio_unstable is not set
        #[cfg(not(tokio_unstable))]
        {
            panic!(
                "tokio_unstable cfg flag is not enabled! \
                 This is required for console-subscriber support. \
                 Check .cargo/config.toml"
            );
        }

        // runtime verification: if we get here, tokio_unstable is enabled
        #[cfg(tokio_unstable)]
        {
            // test passes - verify we can access tokio unstable features
            // tokio::task::JoinSet is an example of a type that uses unstable features
            let _join_set: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
        }
    }

    fn iface(name: &str, addr: [u8; 4]) -> InterfaceIpv4 {
        InterfaceIpv4 {
            name: name.to_string(),
            addr: std::net::Ipv4Addr::new(addr[0], addr[1], addr[2], addr[3]),
        }
    }

    #[test]
    fn choose_best_ipv4_prefers_physical_interfaces() {
        let interfaces = vec![
            iface("docker0", [172, 17, 0, 1]),
            iface("enp3s0", [192, 168, 1, 44]),
            iface("tailscale0", [100, 115, 92, 5]),
        ];
        assert_eq!(
            choose_best_ipv4(&interfaces),
            Some(std::net::Ipv4Addr::new(192, 168, 1, 44))
        );
    }

    #[test]
    fn choose_best_ipv4_deprioritizes_link_local() {
        let interfaces = vec![
            iface("enp0s8", [169, 254, 10, 2]),
            iface("wlan0", [10, 0, 0, 23]),
        ];
        assert_eq!(
            choose_best_ipv4(&interfaces),
            Some(std::net::Ipv4Addr::new(10, 0, 0, 23))
        );
    }

    #[test]
    fn choose_best_ipv4_falls_back_to_loopback() {
        let interfaces = vec![iface("lo", [127, 0, 0, 1]), iface("docker0", [0, 0, 0, 0])];
        assert_eq!(
            choose_best_ipv4(&interfaces),
            Some(std::net::Ipv4Addr::LOCALHOST)
        );
    }

    #[test]
    fn test_get_local_ip_with_explicit_ipv4() {
        // test that providing a valid IPv4 address works
        let result = get_local_ip(Some("192.168.1.100"));
        assert!(result.is_ok(), "should accept valid IPv4 address");
        let ip = result.unwrap();
        assert_eq!(
            ip,
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 1, 100))
        );
    }

    #[test]
    fn test_get_local_ip_with_explicit_loopback() {
        // test that providing loopback address works
        let result = get_local_ip(Some("127.0.0.1"));
        assert!(result.is_ok(), "should accept loopback address");
        let ip = result.unwrap();
        assert_eq!(ip, std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn test_get_local_ip_with_wildcard_resolves_concrete_ipv4() {
        let ip = get_local_ip(Some("0.0.0.0"))
            .expect("wildcard bind IP must resolve to a concrete IPv4 address");
        assert!(ip.is_ipv4(), "expected IPv4 address, got {ip}");
        assert!(
            !ip.is_unspecified(),
            "wildcard bind IP must not advertise unspecified address 0.0.0.0"
        );
    }

    #[tokio::test]
    async fn test_get_tcp_listener_addr_advertises_concrete_ip_for_wildcard_bind() {
        let config = TcpConfig::default();
        let control_listener = create_tcp_control_listener(&config, Some("0.0.0.0"))
            .await
            .expect("control listener must bind 0.0.0.0");
        let data_listener = create_tcp_data_listener(&config, Some("0.0.0.0"))
            .await
            .expect("data listener must bind 0.0.0.0");
        assert!(
            control_listener.local_addr().unwrap().ip().is_unspecified(),
            "wildcard bind must preserve 0.0.0.0 socket binding on control listener"
        );
        assert!(
            data_listener.local_addr().unwrap().ip().is_unspecified(),
            "wildcard bind must preserve 0.0.0.0 socket binding on data listener"
        );
        let control_addr = get_tcp_listener_addr(&control_listener, Some("0.0.0.0"))
            .expect("control listener address resolution must succeed");
        let data_addr = get_tcp_listener_addr(&data_listener, Some("0.0.0.0"))
            .expect("data listener address resolution must succeed");
        assert!(
            !control_addr.ip().is_unspecified(),
            "advertised control addr must be concrete, got {control_addr}"
        );
        assert!(
            !data_addr.ip().is_unspecified(),
            "advertised data addr must be concrete, got {data_addr}"
        );
    }

    #[test]
    fn test_get_local_ip_rejects_ipv6() {
        // test that providing an IPv6 address fails with a good error message
        let result = get_local_ip(Some("::1"));
        assert!(result.is_err(), "should reject IPv6 address");
        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("IPv6 address not supported"),
            "error should mention IPv6 not supported, got: {err_msg}"
        );
        assert!(
            err_msg.contains("0.0.0.0"),
            "error should mention IPv4-only binding, got: {err_msg}"
        );
    }

    #[test]
    fn test_get_local_ip_rejects_ipv6_full() {
        // test that providing a full IPv6 address fails
        let result = get_local_ip(Some("2001:db8::1"));
        assert!(result.is_err(), "should reject IPv6 address");
        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("IPv6 address not supported"),
            "error should mention IPv6 not supported, got: {err_msg}"
        );
    }

    #[test]
    fn test_get_local_ip_rejects_invalid_ip() {
        // test that providing an invalid IP format fails with a good error message
        let result = get_local_ip(Some("not-an-ip"));
        assert!(result.is_err(), "should reject invalid IP format");
        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("invalid IP address"),
            "error should mention invalid IP address, got: {err_msg}"
        );
    }

    #[test]
    fn test_get_local_ip_rejects_invalid_ipv4() {
        // test that providing an invalid IPv4 format fails
        let result = get_local_ip(Some("999.999.999.999"));
        assert!(result.is_err(), "should reject invalid IPv4 address");
        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("invalid IP address"),
            "error should mention invalid IP address, got: {err_msg}"
        );
    }

    /// A real connected pair on loopback. The accepted half is returned so the caller keeps it
    /// alive — dropping it would reset the connection under the socket being inspected.
    async fn connected_pair() -> (tokio::net::TcpStream, tokio::net::TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, accepted) =
            tokio::join!(tokio::net::TcpStream::connect(addr), listener.accept());
        (client.unwrap(), accepted.unwrap().0)
    }

    // the options are read back with getsockopt rather than trusted: a wrong constant, a value the
    // kernel rejects, or a call that a socket2 feature gate silently compiled out would otherwise
    // leave the connection with no liveness detection at all and nothing to show for it.
    #[tokio::test]
    async fn configure_tcp_socket_applies_every_option() {
        let (stream, _accepted) = connected_pair().await;
        configure_control_connection(&stream, 120);
        let sock = socket2::SockRef::from(&stream);
        assert!(stream.nodelay().unwrap(), "TCP_NODELAY must be set");
        assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE must be on");
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            std::time::Duration::from_mins(1),
            "TCP_KEEPIDLE must be half the budget"
        );
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            std::time::Duration::from_secs(10),
            "TCP_KEEPINTVL must be a twelfth of the budget"
        );
        assert_eq!(
            sock.tcp_keepalive_retries().unwrap(),
            TCP_KEEPALIVE_RETRIES,
            "TCP_KEEPCNT must be the configured retry count"
        );
        #[cfg(target_os = "linux")]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            Some(std::time::Duration::from_mins(2)),
            "TCP_USER_TIMEOUT must be the budget itself"
        );
    }

    #[tokio::test]
    async fn configure_tcp_socket_derives_keepalive_from_the_budget() {
        let (stream, _accepted) = connected_pair().await;
        configure_control_connection(&stream, 60);
        let sock = socket2::SockRef::from(&stream);
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            std::time::Duration::from_secs(5)
        );
        #[cfg(target_os = "linux")]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            Some(std::time::Duration::from_mins(1))
        );
    }

    // a budget under 12s would derive a zero interval, which the kernel rejects outright — the
    // whole keepalive call would then fail and leave the connection unprotected
    #[tokio::test]
    async fn configure_tcp_socket_clamps_sub_second_derivations() {
        let (stream, _accepted) = connected_pair().await;
        configure_control_connection(&stream, 1);
        let sock = socket2::SockRef::from(&stream);
        assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE must still be on");
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            std::time::Duration::from_secs(1)
        );
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            std::time::Duration::from_secs(1)
        );
    }

    #[tokio::test]
    async fn configure_tcp_socket_leaves_keepalive_off_when_disabled() {
        let (stream, _accepted) = connected_pair().await;
        configure_control_connection(&stream, 0);
        let sock = socket2::SockRef::from(&stream);
        assert!(
            !sock.keepalive().unwrap(),
            "SO_KEEPALIVE must stay off when the budget is 0"
        );
        #[cfg(target_os = "linux")]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            None,
            "TCP_USER_TIMEOUT must stay at the system default when the budget is 0"
        );
        assert!(
            stream.nodelay().unwrap(),
            "no-delay is not part of liveness detection and must still be set"
        );
    }

    // a data connection must NOT get TCP_USER_TIMEOUT: the destination stops reading for the whole
    // of its per-file iops reservation, and the user timeout would abort that live-but-silent peer
    // — failing a copy that used to merely run slow. Keepalive stays on, so an IDLE data connection
    // to a vanished host is still caught.
    #[tokio::test]
    async fn configure_tcp_socket_omits_user_timeout_on_data_connections() {
        let (stream, _accepted) = connected_pair().await;
        configure_accepted_data_connection(&stream, 120, SendBufferRequest::NONE);
        let sock = socket2::SockRef::from(&stream);
        #[cfg(target_os = "linux")]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            None,
            "a data connection must be left at the system retransmission limit"
        );
        assert!(
            sock.keepalive().unwrap(),
            "keepalive still covers an idle data connection"
        );
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            std::time::Duration::from_mins(1)
        );
        assert_eq!(
            sock.tcp_keepalive_retries().unwrap(),
            TCP_KEEPALIVE_RETRIES,
            "with no user timeout to override it, TCP_KEEPCNT is what ends a dead data connection"
        );
        assert!(stream.nodelay().unwrap());
    }

    #[test]
    fn copy_buffer_and_kept_buffer_default_to_the_profile_size() {
        for (profile, size) in [
            (NetworkProfile::Datacenter, 16 * 1024 * 1024),
            (NetworkProfile::Internet, 2 * 1024 * 1024),
        ] {
            let config = TcpConfig {
                network_profile: profile,
                ..Default::default()
            };
            assert_eq!(config.effective_buffer_size(), size, "{profile:?}");
            assert_eq!(
                config.effective_buffer_retention_limit(),
                size,
                "{profile:?}"
            );
        }
    }

    #[test]
    fn kept_buffer_default_follows_a_smaller_copy_buffer_but_not_a_larger_one() {
        let megabyte = 1024 * 1024;
        for (profile, copy_buffer, kept) in [
            (NetworkProfile::Datacenter, megabyte, megabyte),
            (NetworkProfile::Datacenter, 64 * megabyte, 16 * megabyte),
            (NetworkProfile::Internet, megabyte, megabyte),
            (NetworkProfile::Internet, 16 * megabyte, 2 * megabyte),
        ] {
            let config = TcpConfig {
                network_profile: profile,
                buffer_size: Some(copy_buffer),
                ..Default::default()
            };
            assert_eq!(config.effective_buffer_size(), copy_buffer);
            assert_eq!(
                config.effective_buffer_retention_limit(),
                kept,
                "{profile:?} with a {copy_buffer}-byte copy buffer"
            );
        }
    }

    #[test]
    fn explicit_kept_buffer_limit_overrides_the_profile_size() {
        for limit in [0, 8192, 64 * 1024 * 1024] {
            let config = TcpConfig {
                buffer_retention_limit: Some(limit),
                ..Default::default()
            };
            assert_eq!(config.effective_buffer_retention_limit(), limit);
            assert_eq!(config.effective_buffer_size(), 16 * 1024 * 1024);
        }
    }

    /// The limit for the window this socket may advertise to its peer (`TCP_WINDOW_CLAMP`).
    fn window_limit(socket: &impl std::os::fd::AsRawFd) -> u32 {
        socket_option(socket, libc::IPPROTO_TCP, libc::TCP_WINDOW_CLAMP).unwrap()
    }

    const SEND_BUFFER_FIXED: u32 = 1;

    /// The scale the kernel multiplies this socket's 16-bit window field by on the wire, as a power
    /// of two. It is settled when the connection is made: whatever its buffer, the socket can
    /// never advertise more than `65535 << scale` bytes.
    fn receive_window_scale(socket: &impl std::os::fd::AsRawFd) -> u8 {
        // the start of `struct tcp_info`: byte 6 holds both scales, the receive one in its high half
        let mut info = [0u8; 8];
        let mut length = libc::socklen_t::try_from(info.len()).unwrap();
        // safety: `info` and `length` are valid for writes of the sizes passed
        let result = unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                info.as_mut_ptr().cast(),
                &raw mut length,
            )
        };
        assert_eq!(result, 0, "{:#}", std::io::Error::last_os_error());
        info[6] >> 4
    }

    /// Which of this socket's buffers the kernel treats as fixed by a request, as a set of the two
    /// flags above (`SO_BUF_LOCK`, read back). A kernel before 5.15 cannot say, so every test that
    /// asserts this also compares the buffer sizes, which tell on any kernel.
    fn fixed_buffers(socket: &impl std::os::fd::AsRawFd) -> Option<u32> {
        const SO_BUF_LOCK: libc::c_int = 72;
        match socket_option(socket, libc::SOL_SOCKET, SO_BUF_LOCK) {
            Ok(flags) => Some(flags),
            Err(error) if error.raw_os_error() == Some(libc::ENOPROTOOPT) => None,
            Err(error) => panic!("reading which buffers are fixed failed: {error:#}"),
        }
    }

    /// Assert which buffers are fixed, where the kernel can tell.
    #[track_caller]
    fn assert_fixed_buffers(socket: &impl std::os::fd::AsRawFd, expected: u32, context: &str) {
        if let Some(fixed) = fixed_buffers(socket) {
            assert_eq!(fixed, expected, "{context}");
        }
    }

    fn socket_option(
        socket: &impl std::os::fd::AsRawFd,
        level: libc::c_int,
        name: libc::c_int,
    ) -> std::io::Result<u32> {
        let mut value: u32 = 0;
        let mut length = libc::socklen_t::try_from(std::mem::size_of::<u32>()).unwrap();
        // safety: `value` and `length` are valid for writes of the sizes passed
        let result = unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                level,
                name,
                (&raw mut value).cast(),
                &raw mut length,
            )
        };
        if result == 0 {
            Ok(value)
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    /// The sizes of a socket's send and receive buffers, as the kernel accounts them.
    fn buffer_sizes(socket: &impl std::os::fd::AsRawFd) -> (u32, u32) {
        (
            socket_option(socket, libc::SOL_SOCKET, libc::SO_SNDBUF).unwrap(),
            socket_option(socket, libc::SOL_SOCKET, libc::SO_RCVBUF).unwrap(),
        )
    }

    /// The buffer size the kernel accounts on this host when a socket asks for `size` bytes with
    /// `option` (`SO_SNDBUF` or `SO_RCVBUF`). Asked of a socket that never connects, and not
    /// through the code under test.
    fn granted(option: libc::c_int, size: usize) -> u32 {
        use std::os::fd::AsRawFd;
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let size = libc::c_int::try_from(size).unwrap();
        let length = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).unwrap();
        // safety: `size` is a live integer of the length passed
        let result = unsafe {
            libc::setsockopt(
                probe.as_raw_fd(),
                libc::SOL_SOCKET,
                option,
                (&raw const size).cast(),
                length,
            )
        };
        assert_eq!(result, 0, "{:#}", std::io::Error::last_os_error());
        socket_option(&probe, libc::SOL_SOCKET, option).unwrap()
    }

    /// A request that visibly changes a buffer which starts at `initial` bytes on this host,
    /// with the size the kernel accounts for it.
    ///
    /// A large one, as a real request is, where the host's request limit lets it at least double
    /// the buffer. Otherwise a small one that at least halves it: that is what a host needs whose
    /// buffers start out larger than its request limit allows, such as one with the starting size
    /// raised, or a kernel before 4.20, which enlarges a loopback socket's buffer when it
    /// connects.
    fn telling_request(option: libc::c_int, initial: u32) -> (usize, u32) {
        for size in [4 << 20, 16 << 10] {
            let granted = granted(option, size);
            if granted >= 2 * initial || 2 * granted <= initial {
                return (size, granted);
            }
        }
        panic!("no buffer request changes a socket that starts at {initial} bytes on this host");
    }

    // a receive buffer asked for once the connection exists no longer widens the window on kernels
    // before 6.11: the limit below is set when the connection is established and, for a buffer the
    // kernel treats as fixed, never again. so the request has to be in place before connecting,
    // and this limit, read before any data flows, shows whether it was, on every kernel
    #[tokio::test]
    async fn a_requested_receive_buffer_is_in_place_when_the_connection_is_made() {
        let (untouched, _peer) = connected_pair().await;
        let (_, initial) = buffer_sizes(&untouched);
        let (request, granted) = telling_request(libc::SO_RCVBUF, initial);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (requested, accepted) = tokio::join!(
            connect_tcp_data_requesting(addr, ReceiveBufferRequest::of(request), 0),
            listener.accept()
        );
        let (requested, _accepted) = (requested.unwrap(), accepted.unwrap());
        assert_eq!(
            buffer_sizes(&requested),
            (buffer_sizes(&untouched).0, granted),
            "the receive buffer is the one asked for, the send buffer the kernel's own"
        );
        assert_fixed_buffers(
            &requested,
            0,
            "the receive buffer keeps the size asked for without staying marked as fixed",
        );
        // the limit follows the buffer the socket had when it connected: wider than an untouched
        // socket's for a larger buffer, narrower for a smaller one, and the same if the request
        // came too late
        assert_eq!(
            window_limit(&requested).cmp(&window_limit(&untouched)),
            granted.cmp(&initial),
            "asked too late: with a buffer of {granted} bytes the socket may advertise {}, an \
             untouched one {} with {initial}",
            window_limit(&requested),
            window_limit(&untouched)
        );
        assert!(requested.nodelay().unwrap(), "TCP_NODELAY must be set");
    }

    // a receive buffer that is still marked as fixed when the socket connects makes the kernel
    // choose the connection's window scale for half of that buffer and no more. the scale cannot
    // change later, so the socket could never advertise the rest of its buffer: 0.25 MiB of the
    // 416 KiB a stock request limit grants, where kernels from 6.6 on would use 0.30. from 7.1
    // the window limit that the request leaves does the same without the mark. a small request
    // shows either on any host: it gets no scale at all
    #[tokio::test]
    async fn a_requested_receive_buffer_does_not_narrow_the_window_scale() {
        let (untouched, _peer) = connected_pair().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (requested, accepted) = tokio::join!(
            connect_tcp_data_requesting(addr, ReceiveBufferRequest::of(32 * 1024), 0),
            listener.accept()
        );
        let (requested, _accepted) = (requested.unwrap(), accepted.unwrap());
        assert_eq!(
            buffer_sizes(&requested).1,
            granted(libc::SO_RCVBUF, 32 * 1024),
            "the request must reach the socket"
        );
        // a kernel before 5.15 cannot take the mark off again. it never uses more than half of a
        // buffer for the window either, which is what the narrower scale still covers
        if fixed_buffers(&requested).is_some() {
            assert!(
                receive_window_scale(&requested) >= receive_window_scale(&untouched),
                "the connection can only ever advertise {} bytes, an untouched one {}",
                65535u64 << receive_window_scale(&requested),
                65535u64 << receive_window_scale(&untouched)
            );
        }
    }

    // from kernel 7.1 a request alone leaves a limit on the socket's window, half of the buffer,
    // and the window scale is chosen for that limit when the socket connects, marked or not. so a
    // socket that asked goes into its connection as one that asked for nothing does, with no
    // limit. the kernel sets one from the buffer once the connection exists
    #[test]
    fn a_requested_receive_buffer_leaves_no_window_limit_before_connecting() {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .unwrap();
        configure_data_socket_before_connect(&socket, 0, ReceiveBufferRequest::of(32 * 1024));
        assert_eq!(
            buffer_sizes(&socket).1,
            granted(libc::SO_RCVBUF, 32 * 1024),
            "the request must reach the socket"
        );
        assert_eq!(
            window_limit(&socket),
            0,
            "the request left a limit on the window, and the scale would be chosen for it"
        );
    }

    // only the receive buffer loses its mark. a send buffer that stops being marked is cut by the
    // kernel to the limit of its own growth, which a request is made to get past
    #[test]
    fn only_the_receive_buffer_loses_its_fixed_mark() {
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .unwrap();
        configure_tcp_socket(
            &socket2::SockRef::from(&socket),
            0,
            ConnectionKind::Data,
            Some(32 * 1024),
            Some(32 * 1024),
        );
        assert_eq!(
            buffer_sizes(&socket),
            (
                granted(libc::SO_SNDBUF, 32 * 1024),
                granted(libc::SO_RCVBUF, 32 * 1024)
            )
        );
        assert_fixed_buffers(&socket, SEND_BUFFER_FIXED, "the send buffer stays marked");
    }

    #[tokio::test]
    async fn a_data_connection_made_without_a_request_keeps_the_kernels_own_buffers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(
            connect_tcp_data_requesting(addr, ReceiveBufferRequest::NONE, 0),
            listener.accept()
        );
        let (connected, _accepted) = (connected.unwrap(), accepted.unwrap());
        let (untouched, _peer) = connected_pair().await;
        assert_fixed_buffers(&connected, 0, "nothing was requested");
        assert_eq!(buffer_sizes(&connected), buffer_sizes(&untouched));
        assert_eq!(window_limit(&connected), window_limit(&untouched));
        assert!(connected.nodelay().unwrap(), "TCP_NODELAY must be set");
    }

    // the options of the connecting end of a data connection are set on a socket that has not
    // connected yet. the liveness options must survive that as well as the buffer request does
    #[tokio::test]
    async fn a_data_connection_keeps_the_liveness_options_set_before_it_connected() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(
            connect_tcp_data_requesting(addr, ReceiveBufferRequest::NONE, 120),
            listener.accept()
        );
        let (connected, _accepted) = (connected.unwrap(), accepted.unwrap());
        let sock = socket2::SockRef::from(&connected);
        assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE must be on");
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            std::time::Duration::from_mins(1)
        );
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            std::time::Duration::from_secs(10)
        );
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), TCP_KEEPALIVE_RETRIES);
        #[cfg(target_os = "linux")]
        assert_eq!(
            sock.tcp_user_timeout().unwrap(),
            None,
            "a data connection must be left at the system retransmission limit"
        );
        assert!(connected.nodelay().unwrap(), "TCP_NODELAY must be set");
    }

    #[tokio::test]
    async fn a_requested_send_buffer_is_fixed_on_the_accepted_data_connection() {
        // the accepted half of a pair nobody configured: what the accepting end starts with
        let (_peer, untouched) = connected_pair().await;
        let (initial, _) = buffer_sizes(&untouched);
        let (request, granted) = telling_request(libc::SO_SNDBUF, initial);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(
            tokio::net::TcpStream::connect(addr),
            accept_tcp_data_requesting(&listener, SendBufferRequest::of(request), 0)
        );
        let (_connected, (accepted, _)) = (connected.unwrap(), accepted.unwrap());
        assert_eq!(
            buffer_sizes(&accepted),
            (granted, buffer_sizes(&untouched).1),
            "the send buffer is the one asked for, the receive buffer the kernel's own"
        );
        assert_fixed_buffers(&accepted, SEND_BUFFER_FIXED, "the requested send buffer");
        assert_eq!(window_limit(&accepted), window_limit(&untouched));
        assert!(accepted.nodelay().unwrap(), "TCP_NODELAY must be set");
    }

    #[tokio::test]
    async fn a_data_connection_accepted_without_a_request_keeps_the_kernels_own_buffers() {
        let (_peer, untouched) = connected_pair().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(
            tokio::net::TcpStream::connect(addr),
            accept_tcp_data_requesting(&listener, SendBufferRequest::NONE, 0)
        );
        let (_connected, (accepted, _)) = (connected.unwrap(), accepted.unwrap());
        assert_fixed_buffers(&accepted, 0, "nothing was requested");
        assert_eq!(buffer_sizes(&accepted), buffer_sizes(&untouched));
        assert_eq!(window_limit(&accepted), window_limit(&untouched));
        assert!(accepted.nodelay().unwrap(), "TCP_NODELAY must be set");
    }

    #[tokio::test]
    async fn control_connections_ask_for_no_buffers_at_either_end() {
        let config = TcpConfig::default();
        let listener = create_tcp_control_listener(&config, Some("127.0.0.1"))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let (connected, accepted) = tokio::join!(
            connect_tcp_control(addr, &config),
            accept_tcp_control(&listener, &config)
        );
        let (connected, (accepted, _)) = (connected.unwrap(), accepted.unwrap());
        let (untouched_connected, untouched_accepted) = connected_pair().await;
        assert_fixed_buffers(&connected, 0, "the connecting end");
        assert_fixed_buffers(&accepted, 0, "the accepting end");
        assert_eq!(
            buffer_sizes(&connected),
            buffer_sizes(&untouched_connected),
            "the connecting end"
        );
        assert_eq!(
            buffer_sizes(&accepted),
            buffer_sizes(&untouched_accepted),
            "the accepting end"
        );
    }

    // each end asks only for the buffer its data passes through, and only if this host's limits
    // make the request worth it: whatever they are here, the sockets must match the plan for them
    #[tokio::test]
    async fn data_connections_ask_for_what_this_hosts_limits_call_for() {
        for profile in [NetworkProfile::Datacenter, NetworkProfile::Internet] {
            let config = TcpConfig::default();
            let listener = create_tcp_data_listener(&config, Some("127.0.0.1"))
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let (receiver, sender) = tokio::join!(
                connect_tcp_data(addr, profile, 0),
                accept_tcp_data(&listener, profile, 0)
            );
            let (receiver, (sender, _)) = (receiver.unwrap(), sender.unwrap());
            let (untouched_connected, untouched_accepted) = connected_pair().await;
            let limits = common::host::current().tcp_buffers().ok();
            let size = profile.socket_buffer_size();
            let send = SendBufferRequest::plan(size, limits).size();
            let receive = ReceiveBufferRequest::plan(size, limits).size();
            let untouched_accepted_sizes = buffer_sizes(&untouched_accepted);
            let untouched_connected_sizes = buffer_sizes(&untouched_connected);
            assert_eq!(
                buffer_sizes(&sender),
                (
                    send.map_or(untouched_accepted_sizes.0, |size| granted(
                        libc::SO_SNDBUF,
                        size
                    )),
                    untouched_accepted_sizes.1
                ),
                "{profile:?}: the sending end asks for a send buffer of {send:?} and no other"
            );
            assert_eq!(
                buffer_sizes(&receiver),
                (
                    untouched_connected_sizes.0,
                    receive.map_or(untouched_connected_sizes.1, |size| granted(
                        libc::SO_RCVBUF,
                        size
                    ))
                ),
                "{profile:?}: the receiving end asks for a receive buffer of {receive:?} and no \
                 other"
            );
            assert_fixed_buffers(
                &sender,
                if send.is_some() { SEND_BUFFER_FIXED } else { 0 },
                "the sending end",
            );
            // a requested receive buffer keeps its size but does not stay marked as fixed
            assert_fixed_buffers(&receiver, 0, "the receiving end");
        }
    }
}
