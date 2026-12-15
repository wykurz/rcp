//! Docker test environment helpers for multi-host integration tests.
//!
//! This module provides utilities for running RCP tests across multiple Docker containers that simulate separate hosts with SSH connectivity.

#![allow(dead_code, reason = "shared across Docker test binaries")]

use std::process::{Command, Output};

/// The smallest queue a bandwidth limit gets, in bytes: room for the packets of every connection
/// of the host beside the one that fills the link (see `DockerEnv::add_bandwidth_limit`).
const SHAPER_QUEUE_FLOOR_BYTES: u32 = 64_000;

/// Result type for docker operations
pub(crate) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Print formatted command output for debugging
fn print_command_output(output: &Output, context: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    eprintln!("\n=== RCP COMMAND OUTPUT ({context}) ===");
    if let Some(code) = output.status.code() {
        eprintln!("Exit status: {code}");
    } else {
        eprintln!("Exit status: terminated by signal");
    }
    if !stdout.is_empty() {
        eprintln!("--- STDOUT ---");
        eprintln!("{stdout}");
    }
    if !stderr.is_empty() {
        eprintln!("--- STDERR ---");
        eprintln!("{stderr}");
    }
    eprintln!("=== END RCP OUTPUT ===\n");
}

/// Assert that `status` represents a clean, reported failure (exit 1) rather than a crash.
///
/// `!status.success()` alone also accepts a crash: the workspace builds with `panic = "abort"`, so
/// a panic surfaces as SIGABRT (exit 134, core dump) rather than the intended "print error chain,
/// exit 1" path, and a signal kill shows up as `None`. A loose assertion like that is a real gap
/// worth closing on its own merits, since it accepts any crash in place of the clean failure a
/// test actually means to check for. Reject anything but a clean exit 1, and confirm no panic
/// message leaked out either.
///
/// `combined_output` should be the test's stdout and stderr concatenated: rcp's own errors print
/// via `println!("{err:?}")` (`common/src/lib.rs`), i.e. to stdout, not stderr, so checking only
/// one stream isn't reliable.
pub(crate) fn assert_clean_failure(
    status: std::process::ExitStatus,
    combined_output: &str,
    context: &str,
) {
    assert_eq!(
        status.code(),
        Some(1),
        "{context}: expected a clean, reported error (exit 1), not a crash (134/abort) or a \
         signal kill (None); got code {:?}. output:\n{combined_output}",
        status.code()
    );
    assert!(
        !combined_output.contains("panicked"),
        "{context}: rcp should not panic; output:\n{combined_output}"
    );
}

/// Represents the Docker test environment with multiple containers
pub(crate) struct DockerEnv {
    /// Path to the rcp binary to use
    rcp_binary: String,
}

impl DockerEnv {
    /// Create a new Docker test environment
    ///
    /// Assumes containers are already running (via `just docker-up` from the repository root).
    pub(crate) fn new() -> Result<Self> {
        // check if Docker is available
        let docker_check = Command::new("docker").arg("info").output();
        if docker_check.is_err() || !docker_check?.status.success() {
            return Err("Docker is not available. Is Docker daemon running?".into());
        }
        // check if test containers are running
        let containers_check = Command::new("docker")
            .args(["ps", "--filter", "name=rcp-test", "--format", "{{.Names}}"])
            .output()?;
        let running_containers = String::from_utf8_lossy(&containers_check.stdout);
        if !running_containers.contains("rcp-test-master") {
            return Err(
                "Test containers are not running. Run `just docker-up` from the repository root."
                    .into(),
            );
        }
        Ok(Self {
            rcp_binary: "/home/testuser/.local/bin/rcp".to_string(),
        })
    }

    /// Execute rcp command from master container as testuser
    pub(crate) fn exec_rcp(&self, args: &[&str]) -> Result<Output> {
        let mut cmd = Command::new("docker");
        cmd.args([
            "exec",
            "-u",
            "testuser",
            "rcp-test-master",
            &self.rcp_binary,
        ]);
        // always use verbose output for better debugging in CI
        cmd.arg("-vv");
        cmd.args(args);
        let output = cmd.output()?;
        // print output if command failed (for debugging in CI)
        if !output.status.success() {
            print_command_output(&output, &format!("rcp {}", args.join(" ")));
        }
        Ok(output)
    }

    /// Spawn rcp command in the background, returning a Child handle.
    ///
    /// This allows killing rcpd or the master process while rcp is running.
    /// The caller is responsible for waiting on the child and handling output.
    /// Output is sent to null to avoid pipe buffer blocking issues.
    pub(crate) fn spawn_rcp(&self, args: &[&str]) -> Result<std::process::Child> {
        let mut cmd = Command::new("docker");
        cmd.args([
            "exec",
            "-u",
            "testuser",
            "rcp-test-master",
            &self.rcp_binary,
        ]);
        cmd.arg("-vv");
        cmd.args(args);
        // don't pipe - avoids blocking if output buffer fills
        cmd.stdout(std::process::Stdio::null());
        cmd.stderr(std::process::Stdio::null());
        let child = cmd.spawn()?;
        Ok(child)
    }

    /// Spawn rcp command in the background like [`spawn_rcp`](Self::spawn_rcp), but capture
    /// stdout/stderr to temp files instead of discarding them.
    ///
    /// For callers that need to inspect the output after the process exits (e.g. to confirm a
    /// clean error was reported rather than a panic). Captures to real files rather than
    /// `Stdio::piped()`: `-vv` output is verbose enough to fill a pipe's kernel buffer well before
    /// the process exits, and nothing drains a piped child's output while the caller is off
    /// polling with `try_wait()` - that combination deadlocks the child on a blocked `write()`.
    /// Files have no such limit.
    ///
    /// The caller is responsible for waiting on the child. The returned temp files must be kept
    /// alive (not dropped) until after their content has been read, since dropping unlinks them.
    pub(crate) fn spawn_rcp_capturing(
        &self,
        args: &[&str],
    ) -> Result<(
        std::process::Child,
        tempfile::NamedTempFile,
        tempfile::NamedTempFile,
    )> {
        let mut cmd = Command::new("docker");
        cmd.args([
            "exec",
            "-u",
            "testuser",
            "rcp-test-master",
            &self.rcp_binary,
        ]);
        cmd.arg("-vv");
        cmd.args(args);
        let stdout_file = tempfile::NamedTempFile::new()?;
        let stderr_file = tempfile::NamedTempFile::new()?;
        cmd.stdout(stdout_file.reopen()?);
        cmd.stderr(stderr_file.reopen()?);
        let child = cmd.spawn()?;
        Ok((child, stdout_file, stderr_file))
    }

    /// Execute arbitrary command in a container
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn exec(
        &self,
        container: &str,
        user: Option<&str>,
        args: &[&str],
    ) -> Result<Output> {
        let container_name = format!("rcp-test-{container}");
        let mut cmd = Command::new("docker");
        cmd.arg("exec");
        if let Some(u) = user {
            cmd.args(["-u", u]);
        }
        cmd.arg(&container_name);
        cmd.args(args);
        let output = cmd.output()?;
        Ok(output)
    }

    /// Write a file to a container
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn write_file(&self, container: &str, path: &str, content: &[u8]) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        // a file supplies arbitrary bytes without argument limits or a pipe writer to manage
        let mut input = tempfile::tempfile()?;
        std::io::Write::write_all(&mut input, content)?;
        std::io::Seek::rewind(&mut input)?;
        let output = Command::new("docker")
            .args([
                "exec",
                "-i",
                &container_name,
                "sh",
                "-c",
                "cat > \"$1\"",
                "sh",
                path,
            ])
            .stdin(input)
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to write file {path:?} in {container_name}: {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Read a file from a container
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn read_file(&self, container: &str, path: &str) -> Result<Vec<u8>> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "sh",
                "-c",
                "cat < \"$1\"",
                "sh",
                path,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "Failed to read file: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(output.stdout)
    }

    /// Check if a file exists in a container
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn file_exists(&self, container: &str, path: &str) -> Result<bool> {
        let container_name = format!("rcp-test-{container}");
        // absence is a successful query; Docker failures must remain errors
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "sh",
                "-c",
                "if test -f \"$1\"; then printf true; else printf false; fi",
                "sh",
                path,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to check file {path:?} in {container_name}: {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        match output.stdout.as_slice() {
            b"true" => Ok(true),
            b"false" => Ok(false),
            _ => Err(format!(
                "unexpected file query response for {path:?} in {container_name}: {:?}",
                String::from_utf8_lossy(&output.stdout)
            )
            .into()),
        }
    }

    /// Remove a file from a container
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn remove_file(&self, container: &str, path: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "rm", "-f", "--", path])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to remove file {path:?} in {container_name}: {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Create a file of specified size filled with a pattern.
    ///
    /// This uses `dd` inside the container, avoiding local fixture generation and transfer
    /// for large files.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-a")
    /// * `path` - Path to create the file at
    /// * `size_kb` - Size in kilobytes
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn create_file_with_size(
        &self,
        container: &str,
        path: &str,
        size_kb: u32,
    ) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "dd",
                "if=/dev/zero",
                &format!("of={path}"),
                "bs=1024",
                &format!("count={size_kb}"),
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to create file: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Get the size of a file in a container.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn file_size(&self, container: &str, path: &str) -> Result<u64> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "stat", "-c", "%s", path])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to get file size: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        let size_str = String::from_utf8_lossy(&output.stdout);
        let size = size_str
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("failed to parse file size: {e}"))?;
        Ok(size)
    }

    /// Creates a delayed rcpd wrapper script on a host.
    ///
    /// This creates a wrapper that delays role launches before executing the real rcpd, useful for
    /// testing source-first startup ordering. Version probes bypass the delay so this test helper
    /// preserves the production two-second discovery contract.
    ///
    /// `wrapper_path` allows creating wrappers at the same path on multiple hosts.
    fn create_delayed_rcpd_wrapper_at_path(
        container: &str,
        delay_ms: u64,
        wrapper_path: &str,
    ) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        // create wrapper script using a heredoc to avoid stdin issues
        let delay_sec = format!("{}.{:03}", delay_ms / 1000, delay_ms % 1000);
        let create_script = format!(
            r#"cat > {wrapper_path} <<'WRAPPER_EOF'
#!/bin/sh
# delayed rcpd wrapper for source-first startup tests
if [ "$1" != "--protocol-version" ]; then
    sleep {delay_sec}
fi
# call the real rcpd binary (absolute path to avoid recursion)
exec /home/testuser/.local/bin/rcpd "$@"
WRAPPER_EOF
chmod +x {wrapper_path}"#
        );
        // execute the script creation command
        let output = Command::new("docker")
            .args(["exec", &container_name, "sh", "-c", &create_script])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "Failed to create wrapper script: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Executes rcp with delayed source-role startup.
    ///
    /// This creates wrapper scripts on both source and destination hosts:
    /// - Source: delayed role launch.
    /// - Destination: non-delayed role launch (using the same `--rcpd-path`).
    ///
    /// Both wrappers are created at the same unique path on their respective hosts to avoid
    /// concurrent test interference while ensuring rcp can find them.
    // used in a role-ordering test which is #[ignore]'d by default
    pub(crate) fn exec_rcp_with_delayed_source_rcpd(
        &self,
        source_host: &str,
        dest_host: &str,
        delay_ms: u64,
        args: &[&str],
    ) -> Result<Output> {
        // generate unique wrapper path (same for both hosts)
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let wrapper_path = format!("/tmp/rcpd-delayed-{timestamp}");
        // create delayed wrapper on source host
        Self::create_delayed_rcpd_wrapper_at_path(source_host, delay_ms, &wrapper_path)?;
        // create non-delayed wrapper on destination host (same path)
        Self::create_delayed_rcpd_wrapper_at_path(dest_host, 0, &wrapper_path)?;
        // build rcp args with custom rcpd path
        let mut rcp_args = vec!["--rcpd-path".to_string(), wrapper_path];
        // add original args
        for arg in args {
            rcp_args.push(arg.to_string());
        }
        // convert to &str refs
        let rcp_args_refs: Vec<&str> = rcp_args.iter().map(std::string::String::as_str).collect();
        self.exec_rcp(&rcp_args_refs)
    }

    /// Clean up test files from all containers
    pub(crate) fn cleanup(&self) {
        for container in &["master", "host-a", "host-b"] {
            // remove common test file patterns
            let patterns = &[
                "/tmp/test*",
                "/tmp/role-*",
                "/tmp/rapid-*",
                "/tmp/bidir-*",
                "/tmp/rcpd-delayed*",
            ];
            for pattern in patterns {
                let _ = self.exec(container, None, &["sh", "-c", &format!("rm -rf {pattern}")]);
            }
        }
    }
}

// Note: Drop cleanup removed to avoid interference with concurrent tests.
// Each test is responsible for cleaning up its own files.
// for manual cleanup between test runs, use `just docker-clean` from the repository root

/// Network condition simulation for chaos testing.
///
/// These functions use Linux `tc` (traffic control) to simulate adverse network
/// conditions like latency, packet loss, and bandwidth limits.
///
/// Requirements:
/// - Containers must have `iproute2` package installed
/// - Containers must have `CAP_NET_ADMIN` capability
impl DockerEnv {
    /// Add latency to a container's network interface.
    ///
    /// This adds a fixed delay to all outgoing packets on the specified interface.
    /// Use `clear_network_conditions` to remove the latency.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-a")
    /// * `delay_ms` - Delay in milliseconds to add to each packet
    /// * `jitter_ms` - Optional jitter (variation) in milliseconds
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn add_latency(
        &self,
        container: &str,
        delay_ms: u32,
        jitter_ms: Option<u32>,
    ) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let delay_spec = match jitter_ms {
            Some(jitter) => format!("{delay_ms}ms {jitter}ms"),
            None => format!("{delay_ms}ms"),
        };
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "qdisc",
                "add",
                "dev",
                "eth0",
                "root",
                "netem",
                "delay",
                &delay_spec,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to add latency: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Set packet loss on a container's network interface.
    ///
    /// This replaces any existing root traffic condition so callers can blackhole an active,
    /// bandwidth-limited transfer without briefly releasing its queued packets.
    /// Use `clear_network_conditions` to remove the packet loss.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-a")
    /// * `loss_percent` - Percentage of packets to drop (0.0 to 100.0)
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn add_packet_loss(&self, container: &str, loss_percent: f32) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let loss_spec = format!("{loss_percent}%");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "qdisc",
                "replace",
                "dev",
                "eth0",
                "root",
                "netem",
                "loss",
                &loss_spec,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to add packet loss: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Add bandwidth limit to a container's network interface.
    ///
    /// This limits the outgoing bandwidth using a token bucket filter.
    /// Use `clear_network_conditions` to remove the limit.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-a")
    /// * `rate_kbit` - Maximum rate in kilobits per second
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn add_bandwidth_limit(&self, container: &str, rate_kbit: u32) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let rate_spec = format!("{rate_kbit}kbit");
        // tbf requires a burst and a queue, given as a latency or as a limit in bytes.
        // burst must be at least rate/HZ where HZ is the kernel timer frequency (typically 250-1000).
        // using rate/8 provides a safe margin that works across different kernel configs while
        // keeping burst small enough for effective rate limiting. minimum 32kbit ensures the
        // bucket can hold at least a few packets.
        let burst = std::cmp::max(rate_kbit / 8, 32);
        let burst_spec = format!("{burst}kbit");
        // the queue holds what the rate sends in 400 ms plus one burst, and never less than
        // `SHAPER_QUEUE_FLOOR_BYTES`. Without the floor it is 7,200 bytes at 64 kbit: two packets
        // of a bulk transfer fill it, and every full-size packet of another connection of the
        // same host is refused. Linux retries a packet its own queue refused every half second
        // and aborts the connection after `tcp_retries2` refusals in a row, within ten seconds,
        // which no slow link does to a connection. With the floor those packets wait their turn.
        let queue_bytes = std::cmp::max(
            rate_kbit * 1000 / 8 * 2 / 5 + burst * 1000 / 8,
            SHAPER_QUEUE_FLOOR_BYTES,
        );
        let limit_spec = queue_bytes.to_string();
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "qdisc",
                "add",
                "dev",
                "eth0",
                "root",
                "tbf",
                "rate",
                &rate_spec,
                "burst",
                &burst_spec,
                "limit",
                &limit_spec,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to add bandwidth limit: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Count the packets a container's network interface has refused under its current conditions.
    ///
    /// The count starts at zero when conditions are set, and is zero when none are.
    ///
    /// A bandwidth limit is meant to make a host slow, not to lose its packets. A queue that
    /// refuses a packet of one of the host's own TCP connections leaves that connection retrying
    /// every half second, and Linux aborts it after `tcp_retries2` refusals in a row.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn refused_packets(&self, container: &str) -> Result<u64> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "-s",
                "qdisc",
                "show",
                "dev",
                "eth0",
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to read network statistics: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        // "Sent 286212 bytes 317 pkt (dropped 41, overlimits 502 requeues 0)"
        let statistics = String::from_utf8_lossy(&output.stdout);
        statistics
            .split("(dropped ")
            .nth(1)
            .and_then(|rest| rest.split(',').next())
            .and_then(|count| count.trim().parse().ok())
            .ok_or_else(|| format!("no count of refused packets in: {statistics}").into())
    }

    /// Add combined network conditions (latency + packet loss).
    ///
    /// This is useful for simulating realistic degraded network conditions
    /// where multiple issues occur simultaneously.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-a")
    /// * `delay_ms` - Delay in milliseconds
    /// * `loss_percent` - Percentage of packets to drop
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn add_network_conditions(
        &self,
        container: &str,
        delay_ms: u32,
        loss_percent: f32,
    ) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let delay_spec = format!("{delay_ms}ms");
        let loss_spec = format!("{loss_percent}%");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "qdisc",
                "add",
                "dev",
                "eth0",
                "root",
                "netem",
                "delay",
                &delay_spec,
                "loss",
                &loss_spec,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to add network conditions: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Clear all network conditions from a container's interface.
    ///
    /// This removes any tc qdisc rules, returning the interface to normal operation.
    /// Safe to call even if no conditions were previously set (ignores "not found" errors).
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn clear_network_conditions(&self, container: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "tc",
                "qdisc",
                "del",
                "dev",
                "eth0",
                "root",
            ])
            .output()?;
        // ignore "RTNETLINK answers: No such file or directory" which means no qdisc was set
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stderr.contains("No such file or directory")
                && !stderr.contains("Cannot delete qdisc")
            {
                return Err(format!("failed to clear network conditions: {stderr}").into());
            }
        }
        Ok(())
    }
}

/// Process chaos helpers for testing failure scenarios.
///
/// These functions allow killing, pausing, and resuming rcpd processes
/// to test rcp's behavior when remote processes fail unexpectedly.
impl DockerEnv {
    /// Kill all rcpd processes in a container.
    ///
    /// Uses pkill to send SIGKILL to all processes named "rcpd".
    /// Returns Ok even if no rcpd process was running.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn kill_rcpd(&self, container: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "pkill", "-9", "rcpd"])
            .output()?;
        // pkill returns 1 if no process matched, which is fine
        if !output.status.success() && output.status.code() != Some(1) {
            return Err(format!(
                "failed to kill rcpd: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Pause all rcpd processes in a container (SIGSTOP).
    ///
    /// The process will be frozen until resumed with `resume_rcpd`.
    /// This simulates a hung process.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn pause_rcpd(&self, container: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "pkill", "-STOP", "rcpd"])
            .output()?;
        if !output.status.success() && output.status.code() != Some(1) {
            return Err(format!(
                "failed to pause rcpd: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Resume all paused rcpd processes in a container (SIGCONT).
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn resume_rcpd(&self, container: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "pkill", "-CONT", "rcpd"])
            .output()?;
        if !output.status.success() && output.status.code() != Some(1) {
            return Err(format!(
                "failed to resume rcpd: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Check if any rcpd process is running in a container.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn is_rcpd_running(&self, container: &str) -> Result<bool> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "pgrep", "rcpd"])
            .output()?;
        Ok(output.status.success())
    }

    /// Get PIDs of all rcpd processes in a container.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn get_rcpd_pids(&self, container: &str) -> Result<Vec<u32>> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "pgrep", "rcpd"])
            .output()?;
        if !output.status.success() {
            return Ok(vec![]);
        }
        let pids = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| line.trim().parse::<u32>().ok())
            .collect();
        Ok(pids)
    }
}

/// I/O chaos helpers for testing filesystem error scenarios.
///
/// These functions allow simulating disk full conditions, permission errors,
/// and other I/O failures.
impl DockerEnv {
    /// Mount a tmpfs filesystem at a specified path with a size limit.
    ///
    /// This is useful for simulating disk full (ENOSPC) conditions by creating
    /// a small filesystem that fills up quickly.
    ///
    /// Note: Runs as root since mount requires elevated privileges.
    ///
    /// # Arguments
    /// * `container` - Container name (e.g., "host-b")
    /// * `path` - Mount point path (will be created if it doesn't exist)
    /// * `size_kb` - Size limit in kilobytes
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn mount_tmpfs(&self, container: &str, path: &str, size_kb: u32) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        // create mount point if it doesn't exist (as root)
        let mkdir_output = Command::new("docker")
            .args(["exec", &container_name, "mkdir", "-p", path])
            .output()?;
        if !mkdir_output.status.success() {
            return Err(format!(
                "failed to create mount point: {}",
                String::from_utf8_lossy(&mkdir_output.stderr)
            )
            .into());
        }
        // mount tmpfs with size limit (as root - mount requires elevated privileges)
        let size_spec = format!("size={size_kb}k");
        let output = Command::new("docker")
            .args([
                "exec",
                &container_name,
                "mount",
                "-t",
                "tmpfs",
                "-o",
                &size_spec,
                "tmpfs",
                path,
            ])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to mount tmpfs: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        // make it writable by testuser
        let chown_output = Command::new("docker")
            .args(["exec", &container_name, "chown", "testuser:testuser", path])
            .output()?;
        if !chown_output.status.success() {
            return Err(format!(
                "failed to chown tmpfs: {}",
                String::from_utf8_lossy(&chown_output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Unmount a tmpfs filesystem.
    ///
    /// Safe to call even if nothing is mounted (ignores "not mounted" errors).
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn unmount_tmpfs(&self, container: &str, path: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "umount", path])
            .output()?;
        // ignore "not mounted" errors
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if !stderr.contains("not mounted") && !stderr.contains("no mount point") {
                return Err(format!("failed to unmount tmpfs: {stderr}").into());
            }
        }
        Ok(())
    }

    /// Get available space in bytes at a path in a container.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn available_space(&self, container: &str, path: &str) -> Result<u64> {
        let container_name = format!("rcp-test-{container}");
        // use df to get available space in bytes
        let output = Command::new("docker")
            .args(["exec", &container_name, "df", "--output=avail", "-B1", path])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to get available space: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        // parse output (skip header line)
        let output_str = String::from_utf8_lossy(&output.stdout);
        let avail = output_str
            .lines()
            .nth(1)
            .ok_or("no output from df")?
            .trim()
            .parse::<u64>()
            .map_err(|e| format!("failed to parse df output: {e}"))?;
        Ok(avail)
    }

    /// Change file permissions in a container.
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn chmod(&self, container: &str, path: &str, mode: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "chmod", mode, path])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to chmod: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }

    /// Change file ownership in a container (requires root).
    #[expect(clippy::unused_self, reason = "requires a validated DockerEnv handle")]
    pub(crate) fn chown(&self, container: &str, path: &str, owner: &str) -> Result<()> {
        let container_name = format!("rcp-test-{container}");
        let output = Command::new("docker")
            .args(["exec", &container_name, "chown", owner, path])
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "failed to chown: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(())
    }
}
