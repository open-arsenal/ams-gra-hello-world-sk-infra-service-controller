//! Bare-metal binary runtime adapter.

use crate::adapters::{AdapterError, AdapterOptions, RuntimeAdapter, RuntimeObservation};
use async_trait::async_trait;
use dashmap::DashMap;
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::time::{Duration, timeout};
use tracing::{info, warn};

const FORCE_KILL_CONFIRM_SECS: u64 = 5;

/// Bare-metal binary process execution adapter.
#[derive(Default)]
pub struct BinaryAdapter {
    processes: DashMap<String, Arc<Mutex<Child>>>,
    service_handles: DashMap<String, String>,
    shutdown_timeouts: DashMap<String, u32>,
    stream_tasks: DashMap<String, (tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>)>,
}

impl BinaryAdapter {
    /// Create a new binary execution adapter.
    #[must_use]
    pub fn new() -> Self {
        Self {
            processes: DashMap::new(),
            service_handles: DashMap::new(),
            shutdown_timeouts: DashMap::new(),
            stream_tasks: DashMap::new(),
        }
    }

    fn drain_stream_tasks(&self, handle: &str) {
        if let Some((_, (mut stdout_task, mut stderr_task))) = self.stream_tasks.remove(handle) {
            tokio::spawn(async move {
                let drain_window = Duration::from_millis(250);
                if timeout(drain_window, &mut stdout_task).await.is_err() {
                    stdout_task.abort();
                }
                if timeout(drain_window, &mut stderr_task).await.is_err() {
                    stderr_task.abort();
                }
            });
        }
    }

    fn cleanup_handle(&self, handle: &str) {
        self.processes.remove(handle);
        self.service_handles.retain(|_, v| v != handle);
        self.shutdown_timeouts.remove(handle);
        self.drain_stream_tasks(handle);
    }
}

impl Drop for BinaryAdapter {
    fn drop(&mut self) {
        for entry in &self.stream_tasks {
            let (stdout_task, stderr_task) = entry.value();
            stdout_task.abort();
            stderr_task.abort();
        }
    }
}

fn extract_exit_code(status: ExitStatus) -> Option<i32> {
    if let Some(code) = status.code() {
        return Some(code);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.signal().map(|sig| 128 + sig)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

async fn send_process_group_only_signal(pgid: u32, signal: &str) -> bool {
    let neg_pgid = format!("-{pgid}");
    let sig_arg = format!("-{signal}");

    let status_res = crate::adapters::run_command_output(
        "kill",
        &[sig_arg.as_str(), neg_pgid.as_str()],
        Duration::from_secs(2),
    )
    .await;

    matches!(status_res, Ok(out) if out.status.success())
}

async fn send_process_group_signal(pid: u32, signal: &str) {
    if !send_process_group_only_signal(pid, signal).await {
        let pid_str = pid.to_string();
        let sig_arg = format!("-{signal}");
        let mut fallback = Command::new("kill");
        fallback.kill_on_drop(true);
        fallback.args([&sig_arg, &pid_str]);
        fallback.stdout(Stdio::null());
        fallback.stderr(Stdio::null());
        let _ = timeout(Duration::from_secs(2), fallback.status()).await;
    }
}

fn validate_binary_options(id: &str, options: &AdapterOptions<'_>) -> Result<(), AdapterError> {
    if !crate::adapters::container::is_valid_service_id(id) {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: format!("Invalid service identifier '{id}'"),
        });
    }

    if options.entrypoint.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "entrypoint is not supported by the binary runtime adapter".to_string(),
        });
    }

    if options.network_mode.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "network_mode is not supported by the binary runtime adapter".to_string(),
        });
    }

    if options.volumes.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "volumes are not supported by the binary runtime adapter".to_string(),
        });
    }

    if options.ports.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "ports are not supported by the binary runtime adapter".to_string(),
        });
    }

    if options.cpu.is_some() || options.memory.is_some() || !options.networks.is_empty() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "resource allocations (cpu, memory, networks) are not supported by the binary runtime adapter".to_string(),
        });
    }

    crate::adapters::validate_env_vars(id, options.env, false)
}

#[async_trait]
impl RuntimeAdapter for BinaryAdapter {
    async fn start(
        &self,
        id: &str,
        reference: &str,
        options: AdapterOptions<'_>,
    ) -> Result<String, AdapterError> {
        validate_binary_options(id, &options)?;

        let prev_handle = self.service_handles.get(id).map(|e| e.value().clone());
        if let Some(prev) = prev_handle
            && self.processes.contains_key(&prev)
        {
            self.stop_with_timeout(id, &prev, options.shutdown_timeout_seconds)
                .await?;
        }

        info!(service = id, binary = reference, "Starting binary process");

        let mut cmd = Command::new(reference);
        cmd.kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        if let Some(args) = options.command {
            cmd.args(args);
        }
        if let Some(envs) = options.env {
            for var in envs {
                if let Some((k, v)) = var.split_once('=') {
                    cmd.env(k.trim(), v);
                }
            }
        }

        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| AdapterError::StartFailed {
                id: id.to_string(),
                reason: e.to_string(),
            })?;

        let pid = child.id().ok_or_else(|| AdapterError::StartFailed {
            id: id.to_string(),
            reason: "Child process did not return a valid PID".to_string(),
        })?;

        let stdout_task = child.stdout.take().map_or_else(
            || tokio::spawn(async {}),
            |stdout| {
                tokio::spawn(crate::adapters::stream_reader_lines(
                    stdout,
                    id.to_string(),
                    "binary",
                    false,
                ))
            },
        );

        let stderr_task = child.stderr.take().map_or_else(
            || tokio::spawn(async {}),
            |stderr| {
                tokio::spawn(crate::adapters::stream_reader_lines(
                    stderr,
                    id.to_string(),
                    "binary",
                    true,
                ))
            },
        );

        let handle = pid.to_string();
        let timeout_secs = options.shutdown_timeout_seconds.max(1);
        self.shutdown_timeouts.insert(handle.clone(), timeout_secs);
        self.stream_tasks
            .insert(handle.clone(), (stdout_task, stderr_task));
        self.processes
            .insert(handle.clone(), Arc::new(Mutex::new(child)));
        self.service_handles.insert(id.to_string(), handle.clone());

        Ok(handle)
    }

    async fn stop(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
        let timeout_secs = self
            .shutdown_timeouts
            .get(handle)
            .map_or(10, |entry| *entry.value());
        self.stop_with_timeout(id, handle, timeout_secs).await
    }

    async fn stop_with_timeout(
        &self,
        id: &str,
        handle: &str,
        shutdown_timeout_seconds: u32,
    ) -> Result<(), AdapterError> {
        info!(
            service = id,
            pid = handle,
            shutdown_timeout_seconds,
            "Stopping binary process"
        );

        let Some(child_arc) = self
            .processes
            .get(handle)
            .map(|entry| Arc::clone(entry.value()))
        else {
            self.cleanup_handle(handle);
            return Ok(());
        };

        let mut child = child_arc.lock().await;

        match child.try_wait() {
            Ok(Some(_)) => {
                if let Ok(pgid) = handle.parse::<u32>() {
                    let _ = send_process_group_only_signal(pgid, "KILL").await;
                }
                drop(child);
                self.cleanup_handle(handle);
                return Ok(());
            }
            Ok(None) => {}
            Err(e) => {
                return Err(AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: format!("Failed to inspect process '{handle}' before stop: {e}"),
                });
            }
        }

        let pid = child
            .id()
            .or_else(|| handle.parse::<u32>().ok())
            .ok_or_else(|| AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!("Invalid PID handle '{handle}'"),
            })?;

        send_process_group_signal(pid, "TERM").await;

        let grace_duration = Duration::from_secs(u64::from(shutdown_timeout_seconds.max(1)));
        match crate::adapters::wait_child_bounded(&mut child, grace_duration).await {
            Ok(_) => {
                let _ = send_process_group_only_signal(pid, "KILL").await;
                drop(child);
                self.cleanup_handle(handle);
                return Ok(());
            }
            Err(crate::adapters::CommandError::Io(e)) => {
                return Err(AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: format!("Failed waiting for process '{handle}' during SIGTERM: {e}"),
                });
            }
            Err(crate::adapters::CommandError::TimedOut) => {
                warn!(
                    service = id,
                    pid = handle,
                    shutdown_timeout_seconds,
                    "Graceful SIGTERM timed out; escalating to SIGKILL"
                );
            }
        }

        send_process_group_signal(pid, "KILL").await;
        let _ = child.start_kill();

        match crate::adapters::wait_child_bounded(
            &mut child,
            Duration::from_secs(FORCE_KILL_CONFIRM_SECS),
        )
        .await
        {
            Ok(_) => {
                drop(child);
                self.cleanup_handle(handle);
                Ok(())
            }
            Err(crate::adapters::CommandError::Io(e)) => {
                self.drain_stream_tasks(handle);
                Err(AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: format!("Failed to reap process '{handle}' after SIGKILL: {e}"),
                })
            }
            Err(crate::adapters::CommandError::TimedOut) => {
                self.drain_stream_tasks(handle);
                Err(AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: format!(
                        "Process '{handle}' did not terminate within {FORCE_KILL_CONFIRM_SECS}s after SIGKILL"
                    ),
                })
            }
        }
    }

    async fn remove(&self, _id: &str, handle: &str) -> Result<(), AdapterError> {
        if !self.processes.contains_key(handle) {
            self.cleanup_handle(handle);
        }
        Ok(())
    }

    async fn observe(&self, handle: &str) -> RuntimeObservation {
        let Some(child_arc) = self
            .processes
            .get(handle)
            .map(|entry| Arc::clone(entry.value()))
        else {
            return RuntimeObservation::Stopped { exit_code: None };
        };

        let Ok(mut child) = child_arc.try_lock() else {
            return RuntimeObservation::Running {
                handle: handle.to_string(),
            };
        };

        let status = match child.try_wait() {
            Ok(Some(status)) => status,
            Ok(None) => {
                return RuntimeObservation::Running {
                    handle: handle.to_string(),
                };
            }
            Err(_) => return RuntimeObservation::Unknown,
        };

        let exit_code = extract_exit_code(status);
        if let Ok(pgid) = handle.parse::<u32>() {
            let _ = send_process_group_only_signal(pgid, "KILL").await;
        }
        drop(child);
        self.cleanup_handle(handle);
        RuntimeObservation::Stopped { exit_code }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn wait_for_process_exit(pid: &str) -> bool {
        let status_path = format!("/proc/{pid}/status");
        for _ in 0..40 {
            let alive = std::fs::read_to_string(&status_path).is_ok_and(|status| {
                !status.lines().any(|line| {
                    line.starts_with("State:") && (line.contains('Z') || line.contains('X'))
                })
            });
            if !alive {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        false
    }

    #[tokio::test]
    async fn starts_and_stops_test_process() {
        let adapter = BinaryAdapter::new();
        let cmd = vec!["10".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };
        let handle = adapter
            .start("sleep-test", "sleep", opts)
            .await
            .expect("should spawn sleep");

        let obs = adapter.observe(&handle).await;
        assert!(matches!(obs, RuntimeObservation::Running { .. }));

        adapter
            .stop("sleep-test", &handle)
            .await
            .expect("should stop sleep");

        let obs_after = adapter.observe(&handle).await;
        assert_eq!(obs_after, RuntimeObservation::Stopped { exit_code: None });
    }

    #[tokio::test]
    async fn restarting_same_service_id_stops_previous_process() {
        let adapter = BinaryAdapter::new();
        let cmd = vec!["30".to_string()];
        let h1 = adapter
            .start(
                "dup-svc",
                "sleep",
                AdapterOptions {
                    command: Some(&cmd),
                    shutdown_timeout_seconds: 1,
                    ..Default::default()
                },
            )
            .await
            .expect("should spawn first sleep");

        let h2 = adapter
            .start(
                "dup-svc",
                "sleep",
                AdapterOptions {
                    command: Some(&cmd),
                    shutdown_timeout_seconds: 1,
                    ..Default::default()
                },
            )
            .await
            .expect("should stop first sleep and spawn second sleep");

        assert_ne!(h1, h2);
        assert_eq!(
            adapter.observe(&h1).await,
            RuntimeObservation::Stopped { exit_code: None }
        );
        assert!(matches!(
            adapter.observe(&h2).await,
            RuntimeObservation::Running { .. }
        ));

        adapter.stop("dup-svc", &h2).await.expect("should stop h2");
    }

    #[tokio::test]
    async fn terminates_entire_process_group_including_grandchildren() {
        let adapter = BinaryAdapter::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("grandchild.pid");
        let script = format!("sleep 30 & echo $! > {} && wait", pid_file.display());
        let cmd = vec!["-c".to_string(), script];
        let opts = AdapterOptions {
            command: Some(&cmd),
            shutdown_timeout_seconds: 2,
            ..Default::default()
        };

        let handle = adapter
            .start("pgid-test", "sh", opts)
            .await
            .expect("should spawn shell with background grandchild");

        for _ in 0..20 {
            if pid_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let grandchild_pid = std::fs::read_to_string(&pid_file)
            .expect("grandchild pid file should exist")
            .trim()
            .to_string();

        adapter
            .stop("pgid-test", &handle)
            .await
            .expect("should stop process group");

        assert!(
            wait_for_process_exit(&grandchild_pid).await,
            "Grandchild process {grandchild_pid} should be terminated with its process group"
        );
    }

    #[tokio::test]
    async fn escalates_to_sigkill_when_process_ignores_sigterm() {
        let adapter = BinaryAdapter::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let ready_file = dir.path().join("trap_ready");
        let cmd = vec![
            "-c".to_string(),
            format!(
                "trap '' TERM; echo ready > {}; while :; do sleep 0.2; done",
                ready_file.display()
            ),
        ];
        let opts = AdapterOptions {
            command: Some(&cmd),
            shutdown_timeout_seconds: 1,
            ..Default::default()
        };
        let handle = adapter
            .start("ignore-term-test", "sh", opts)
            .await
            .expect("should spawn trap shell");

        for _ in 0..40 {
            if ready_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(ready_file.exists(), "trap shell should signal readiness");

        let start = tokio::time::Instant::now();
        adapter
            .stop("ignore-term-test", &handle)
            .await
            .expect("should escalate to SIGKILL and reap process");
        let elapsed = start.elapsed();

        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(5),
            "Expected ~1s SIGTERM grace before SIGKILL, elapsed: {elapsed:?}"
        );
        assert_eq!(
            adapter.observe(&handle).await,
            RuntimeObservation::Stopped { exit_code: None }
        );
    }

    #[tokio::test]
    async fn observe_reports_signal_exit_code_on_crash() {
        let adapter = BinaryAdapter::new();
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("crash_grandchild.pid");
        let script = format!(
            "sleep 30 & echo $! > {} && kill -KILL $$",
            pid_file.display()
        );
        let cmd = vec!["-c".to_string(), script];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };
        let handle = adapter
            .start("sigkill-crash-test", "sh", opts)
            .await
            .expect("should spawn shell");

        for _ in 0..20 {
            if pid_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let grandchild_pid = std::fs::read_to_string(&pid_file)
            .expect("grandchild pid file should exist")
            .trim()
            .to_string();

        let mut obs = RuntimeObservation::Unknown;
        for _ in 0..20 {
            obs = adapter.observe(&handle).await;
            if matches!(obs, RuntimeObservation::Stopped { .. }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            obs,
            RuntimeObservation::Stopped {
                exit_code: Some(137)
            }
        );

        assert!(
            wait_for_process_exit(&grandchild_pid).await,
            "Grandchild process {grandchild_pid} should be cleaned up when observe() reaps crashed leader"
        );
    }

    #[tokio::test]
    async fn rejects_unsupported_binary_features() {
        let adapter = BinaryAdapter::new();
        let vols = vec!["/tmp:/tmp".to_string()];
        let cmd = vec!["1".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            volumes: Some(&vols),
            ..Default::default()
        };
        let res = adapter.start("reject-test", "sleep", opts).await;
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));

        let bad_env = vec!["INVALID_ENV_WITHOUT_EQUALS".to_string()];
        let bad_env_opts = AdapterOptions {
            env: Some(&bad_env),
            ..Default::default()
        };
        let res_env = adapter
            .start("reject-env-test", "sleep", bad_env_opts)
            .await;
        assert!(matches!(res_env, Err(AdapterError::StartFailed { .. })));
    }

    #[tokio::test]
    async fn captures_stdout_and_stderr_stream() {
        let adapter = BinaryAdapter::new();
        let cmd = vec![
            "-c".to_string(),
            "echo stdout_msg && echo stderr_msg >&2".to_string(),
        ];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };

        let handle = adapter
            .start("stream-test", "sh", opts)
            .await
            .expect("should spawn shell");

        tokio::time::sleep(Duration::from_millis(200)).await;

        let obs = adapter.observe(&handle).await;
        assert_eq!(obs, RuntimeObservation::Stopped { exit_code: Some(0) });
    }

    #[tokio::test]
    async fn stopping_already_stopped_process_is_ok() {
        let adapter = BinaryAdapter::new();
        let cmd = vec!["-c".to_string(), "exit 0".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };

        let handle = adapter
            .start("exited-test", "sh", opts)
            .await
            .expect("should spawn shell");

        tokio::time::sleep(Duration::from_millis(200)).await;

        let res = adapter.stop("exited-test", &handle).await;
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn fails_on_invalid_service_id() {
        let adapter = BinaryAdapter::new();
        let opts = AdapterOptions::default();
        let res = adapter.start("invalid service id!", "sleep", opts).await;
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));
    }

    #[tokio::test]
    async fn fails_on_nonexistent_executable() {
        let adapter = BinaryAdapter::new();
        let opts = AdapterOptions::default();
        let res = adapter
            .start("nonexistent-test", "/nonexistent/path/to/binary", opts)
            .await;
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));
    }

    #[tokio::test]
    async fn observing_untracked_pid_returns_stopped() {
        let adapter = BinaryAdapter::new();
        let obs = adapter.observe("99999999").await;
        assert_eq!(obs, RuntimeObservation::Stopped { exit_code: None });
    }
}
