//! Runtime adapter module for service execution and lifecycle control.

pub mod binary;
pub mod container;
pub mod http;
pub mod systemd;

pub use container::{is_safe_volume_mount, is_valid_port_mapping, is_valid_service_id};

use async_trait::async_trait;
use thiserror::Error;

/// Errors that occur during runtime adapter operations.
#[derive(Debug, Error)]
pub enum AdapterError {
    /// Service launch failed.
    #[error("Failed to start service '{id}': {reason}")]
    StartFailed {
        /// Target service identifier.
        id: String,
        /// Failure details.
        reason: String,
    },
    /// Service shutdown failed.
    #[error("Failed to stop service '{id}': {reason}")]
    StopFailed {
        /// Target service identifier.
        id: String,
        /// Failure details.
        reason: String,
    },
}

/// Observed runtime execution status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeObservation {
    /// Container is running and still inside its startup healthcheck grace window.
    Starting {
        /// Container ID.
        handle: String,
    },
    /// Service is actively running (and healthy if a container healthcheck is configured).
    Running {
        /// Process identifier or container ID.
        handle: String,
    },
    /// Container is running but its native healthcheck reported `unhealthy`.
    Unhealthy {
        /// Container ID.
        handle: String,
        /// Diagnostic failure detail.
        reason: String,
    },
    /// Service stopped with exit code.
    Stopped {
        /// Process exit code if available.
        exit_code: Option<i32>,
    },
    /// Service state is unknown.
    Unknown,
}

/// Execution options passed to a runtime adapter when starting a service.
#[derive(Debug, Clone)]
pub struct AdapterOptions<'a> {
    /// Overriding command arguments.
    pub command: Option<&'a [String]>,
    /// Entrypoint override.
    pub entrypoint: Option<&'a [String]>,
    /// Network mode (`host`, `bridge`, etc.).
    pub network_mode: Option<&'a str>,
    /// Environment variables (KEY=VALUE).
    pub env: Option<&'a [String]>,
    /// Container port mappings (`host_port:container_port`).
    pub ports: Option<&'a [String]>,
    /// Container volume mounts (`host_path:container_path`).
    pub volumes: Option<&'a [String]>,
    /// Central Processing Unit (CPU) core allocation request.
    pub cpu: Option<&'a str>,
    /// Memory allocation request.
    pub memory: Option<&'a str>,
    /// Named networks to attach (`--network`).
    pub networks: &'a [String],
    /// Maximum startup duration in seconds before start fails.
    pub startup_timeout_seconds: u32,
    /// Graceful shutdown timeout in seconds before forced termination.
    pub shutdown_timeout_seconds: u32,
}

impl Default for AdapterOptions<'_> {
    fn default() -> Self {
        Self {
            command: None,
            entrypoint: None,
            network_mode: None,
            env: None,
            ports: None,
            volumes: None,
            cpu: None,
            memory: None,
            networks: &[],
            startup_timeout_seconds: 30,
            shutdown_timeout_seconds: 10,
        }
    }
}

/// Async interface for runtime execution adapters.
#[async_trait]
pub trait RuntimeAdapter: Send + Sync {
    /// Start a service process or container.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::StartFailed`] if execution fails.
    async fn start(
        &self,
        id: &str,
        reference: &str,
        options: AdapterOptions<'_>,
    ) -> Result<String, AdapterError>;

    /// Stop a running service process or container.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::StopFailed`] if termination fails.
    async fn stop(&self, id: &str, handle: &str) -> Result<(), AdapterError>;

    /// Stop a running service process or container enforcing a graceful shutdown timeout
    /// before escalating to forced termination.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::StopFailed`] if termination or confirmation fails.
    async fn stop_with_timeout(
        &self,
        id: &str,
        handle: &str,
        _shutdown_timeout_seconds: u32,
    ) -> Result<(), AdapterError> {
        self.stop(id, handle).await
    }

    /// Remove a stopped or failed service container or process.
    ///
    /// # Errors
    ///
    /// Returns [`AdapterError::StopFailed`] if removal fails.
    async fn remove(&self, _id: &str, _handle: &str) -> Result<(), AdapterError> {
        Ok(())
    }

    /// Observe the current status of a service handle.
    async fn observe(&self, handle: &str) -> RuntimeObservation;
}

/// Maximum number of bytes buffered per subprocess log line or chunk to prevent unbounded heap growth.
pub(crate) const MAX_LOG_LINE_BYTES: usize = 4096;

/// Read a single line or bounded chunk (at most [`MAX_LOG_LINE_BYTES`] bytes) from an async buffered
/// stream, reusing `buf` across calls so newline-less or non-UTF-8 output cannot grow heap memory unboundedly.
pub(crate) async fn read_bounded_line<R>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> std::io::Result<Option<String>>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    use tokio::io::AsyncBufReadExt;

    buf.clear();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        let remaining_cap = MAX_LOG_LINE_BYTES.saturating_sub(buf.len());
        let window = &available[..available.len().min(remaining_cap)];
        if let Some(newline_pos) = window.iter().position(|&b| b == b'\n') {
            buf.extend_from_slice(&window[..newline_pos]);
            reader.consume(newline_pos + 1);
            break;
        }
        let copy_len = window.len();
        buf.extend_from_slice(window);
        reader.consume(copy_len);
        if buf.len() >= MAX_LOG_LINE_BYTES {
            break;
        }
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    Ok(Some(String::from_utf8_lossy(buf).into_owned()))
}

/// Validate `KEY=VALUE` environment variable entries for a runtime adapter.
pub(crate) fn validate_env_vars(
    id: &str,
    envs: Option<&[String]>,
    disallow_leading_dash: bool,
) -> Result<(), AdapterError> {
    let Some(envs) = envs else {
        return Ok(());
    };
    for env in envs {
        let Some((k, _)) = env.split_once('=') else {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid environment variable '{env}': expected KEY=VALUE"),
            });
        };
        let trimmed = k.trim();
        if trimmed.is_empty() || (disallow_leading_dash && k.starts_with('-')) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid environment variable key in '{env}'"),
            });
        }
    }
    Ok(())
}

/// Stream bounded lines from an async reader to `tracing` under `service_id`.
///
/// Container runtime streams (`podman` and `docker`) are logged neutrally at `INFO` with
/// explicit `stream` channel metadata so application informational output written to `stderr`
/// is not fabricated into controller `WARN` records.
pub(crate) async fn stream_reader_lines<R>(
    reader: R,
    service_id: String,
    runtime_kind: &'static str,
    is_stderr: bool,
) where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut buf_reader = tokio::io::BufReader::new(reader);
    let mut buf = Vec::with_capacity(MAX_LOG_LINE_BYTES);
    while let Ok(Some(line)) = read_bounded_line(&mut buf_reader, &mut buf).await {
        match (runtime_kind, is_stderr) {
            ("binary", false) => {
                tracing::info!(target: "service::stdout", service = %service_id, stream = "stdout", "{line}");
            }
            ("binary", true) => {
                tracing::warn!(target: "service::stderr", service = %service_id, stream = "stderr", "{line}");
            }
            ("podman", false) => {
                tracing::info!(target: "podman::stdout", service = %service_id, stream = "stdout", "{line}");
            }
            ("podman", true) => {
                tracing::info!(target: "podman::stderr", service = %service_id, stream = "stderr", "{line}");
            }
            ("docker", false) => {
                tracing::info!(target: "docker::stdout", service = %service_id, stream = "stdout", "{line}");
            }
            ("docker", true) => {
                tracing::info!(target: "docker::stderr", service = %service_id, stream = "stderr", "{line}");
            }
            (_, false) => {
                tracing::info!(target: "systemd::stdout", service = %service_id, stream = "stdout", "{line}");
            }
            (_, true) => {
                tracing::warn!(target: "systemd::stderr", service = %service_id, stream = "stderr", "{line}");
            }
        }
    }
}

/// Spawn a background task that runs `cmd` (`podman logs -f`, `docker logs -f`, or `journalctl -f`), streams its
/// bounded stdout/stderr lines to `tracing`, and kills the follower child when aborted or dropped.
pub(crate) fn spawn_log_follower_task(
    bin: String,
    args: Vec<String>,
    service_id: String,
    runtime_kind: &'static str,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut child_opt = None;
        for _ in 0..5 {
            let mut cmd = tokio::process::Command::new(&bin);
            cmd.kill_on_drop(true);
            cmd.args(&args);
            cmd.stdout(std::process::Stdio::piped());
            cmd.stderr(std::process::Stdio::piped());
            match cmd.spawn() {
                Ok(child) => {
                    child_opt = Some(child);
                    break;
                }
                Err(e) if e.raw_os_error() == Some(26) => {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(_) => break,
            }
        }

        if let Some(mut child) = child_opt {
            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            let sid_out = service_id.clone();
            let stdout_fut = async move {
                if let Some(out) = stdout {
                    stream_reader_lines(out, sid_out, runtime_kind, false).await;
                }
            };
            let stderr_fut = async move {
                if let Some(err) = stderr {
                    stream_reader_lines(err, service_id, runtime_kind, true).await;
                }
            };
            let wait_fut = async {
                let _ = child.wait().await;
            };
            tokio::join!(stdout_fut, stderr_fut, wait_fut);
        }
    })
}

/// Error returned by bounded subprocess execution or wait helpers.
#[derive(Debug)]
pub(crate) enum CommandError {
    /// Subprocess execution or wait exceeded the configured deadline.
    TimedOut,
    /// OS-level process spawn, pipe, or wait I/O error.
    Io(std::io::Error),
}

/// Execute a command within `timeout_duration` and collect its output, retrying transient Linux
/// `ETXTBSY` (`os error 26`) races that can occur when parallel test threads fork while a temporary script is closing.
pub(crate) async fn run_command_output<S>(
    bin: &str,
    args: &[S],
    timeout_duration: std::time::Duration,
) -> Result<std::process::Output, CommandError>
where
    S: AsRef<std::ffi::OsStr> + Sync,
{
    let exec_fut = async {
        let mut last_err = None;
        for _ in 0..5 {
            let mut cmd = tokio::process::Command::new(bin);
            cmd.kill_on_drop(true);
            cmd.args(args);
            match cmd.output().await {
                Ok(out) => return Ok(out),
                Err(e) if e.raw_os_error() == Some(26) => {
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| std::io::Error::other("command execution failed")))
    };

    tokio::time::timeout(timeout_duration, exec_fut)
        .await
        .map_err(|_| CommandError::TimedOut)?
        .map_err(CommandError::Io)
}

/// Wait for a spawned child process to exit within `timeout_duration`.
pub(crate) async fn wait_child_bounded(
    child: &mut tokio::process::Child,
    timeout_duration: std::time::Duration,
) -> Result<std::process::ExitStatus, CommandError> {
    tokio::time::timeout(timeout_duration, child.wait())
        .await
        .map_err(|_| CommandError::TimedOut)?
        .map_err(CommandError::Io)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reads_bounded_lines_without_unbounded_growth_on_newlineless_or_non_utf8_streams() {
        let mut payload = vec![b'a'; MAX_LOG_LINE_BYTES * 2 + 100];
        payload.extend_from_slice(b"\nshort\r\n\xff\xfebinary\n");

        let mut reader = tokio::io::BufReader::with_capacity(1024, &payload[..]);
        let mut buf = Vec::with_capacity(MAX_LOG_LINE_BYTES);

        let chunk1 = read_bounded_line(&mut reader, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk1.len(), MAX_LOG_LINE_BYTES);
        assert!(buf.capacity() <= MAX_LOG_LINE_BYTES);

        let chunk2 = read_bounded_line(&mut reader, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk2.len(), MAX_LOG_LINE_BYTES);

        let chunk3 = read_bounded_line(&mut reader, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(chunk3.len(), 100);

        let line4 = read_bounded_line(&mut reader, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(line4, "short");

        let line5 = read_bounded_line(&mut reader, &mut buf)
            .await
            .unwrap()
            .unwrap();
        assert!(line5.ends_with("binary"));

        assert!(
            read_bounded_line(&mut reader, &mut buf)
                .await
                .unwrap()
                .is_none()
        );

        // Single-buffer slice (&[u8] exposes all bytes at once) must preserve tail past MAX_LOG_LINE_BYTES
        let mut one_buf = vec![b'x'; MAX_LOG_LINE_BYTES];
        one_buf.extend_from_slice(b"tail\n");
        let mut slice: &[u8] = &one_buf;
        assert_eq!(
            read_bounded_line(&mut slice, &mut buf)
                .await
                .unwrap()
                .unwrap()
                .len(),
            MAX_LOG_LINE_BYTES
        );
        assert_eq!(
            read_bounded_line(&mut slice, &mut buf)
                .await
                .unwrap()
                .as_deref(),
            Some("tail")
        );
        assert!(
            read_bounded_line(&mut slice, &mut buf)
                .await
                .unwrap()
                .is_none()
        );
    }
}
