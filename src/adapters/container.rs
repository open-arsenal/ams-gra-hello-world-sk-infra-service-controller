//! OCI container execution adapter supporting Podman and Docker CLIs.

use crate::adapters::{
    AdapterError, AdapterOptions, CommandError, RuntimeAdapter, RuntimeObservation,
    run_command_output,
};
use async_trait::async_trait;
use dashmap::DashMap;
use std::process::Stdio;
use tokio::process::Command;
use tokio::time::{Duration, Instant, sleep, timeout};
use tracing::{info, warn};

const OBSERVE_TIMEOUT_SECS: u64 = 2;
const FORCE_KILL_CONFIRM_SECS: u64 = 5;
const LOG_STREAM_TAIL_LINES: &str = "200";

/// Container runtime execution adapter supporting both Podman and Docker CLIs.
#[derive(Default)]
pub struct ContainerAdapter {
    log_tasks: DashMap<String, tokio::task::JoinHandle<()>>,
    service_handles: DashMap<String, String>,
    shutdown_timeouts: DashMap<String, u32>,
    engine_bin: Option<String>,
}

impl ContainerAdapter {
    /// Create a container adapter resolved once at startup from explicit configuration
    /// (`SERVICE_CONTROLLER_CONTAINER_RUNTIME` / `CONTAINER_RUNTIME`) or `PATH` (`podman` > `docker`).
    ///
    /// If neither an explicit runtime nor an installed CLI is present, the adapter initializes with
    /// no engine so non-container deployments still start cleanly while `runtime: container`
    /// launches fail immediately with an actionable [`AdapterError::StartFailed`].
    #[must_use]
    pub fn new(configured_runtime: Option<&str>) -> Self {
        let engine_bin = resolve_engine_bin(
            configured_runtime,
            command_in_path("podman"),
            command_in_path("docker"),
        )
        .map(str::to_string);
        Self {
            log_tasks: DashMap::new(),
            service_handles: DashMap::new(),
            shutdown_timeouts: DashMap::new(),
            engine_bin,
        }
    }

    #[cfg(test)]
    fn with_engine_bin(bin: impl Into<String>) -> Self {
        Self {
            log_tasks: DashMap::new(),
            service_handles: DashMap::new(),
            shutdown_timeouts: DashMap::new(),
            engine_bin: Some(bin.into()),
        }
    }

    fn bin(&self) -> Option<&str> {
        self.engine_bin.as_deref()
    }

    fn start_bin(&self, id: &str) -> Result<&str, AdapterError> {
        self.bin().ok_or_else(|| AdapterError::StartFailed {
            id: id.to_string(),
            reason: "No container runtime found: install 'podman' or 'docker' in PATH, or set SERVICE_CONTROLLER_CONTAINER_RUNTIME / CONTAINER_RUNTIME".to_string(),
        })
    }

    fn stop_bin(&self, id: &str) -> Result<&str, AdapterError> {
        self.bin().ok_or_else(|| AdapterError::StopFailed {
            id: id.to_string(),
            reason: "No container runtime configured or available in PATH".to_string(),
        })
    }

    fn start_log_stream(&self, service_id: &str, container_id: &str) {
        self.abort_log_stream(service_id, container_id);
        self.service_handles
            .insert(service_id.to_string(), container_id.to_string());

        let Some(bin) = self.bin() else {
            return;
        };

        let args = vec![
            "logs".to_string(),
            "-f".to_string(),
            "--tail".to_string(),
            LOG_STREAM_TAIL_LINES.to_string(),
            container_id.to_string(),
        ];
        let label = if is_docker_engine(bin) {
            "docker"
        } else {
            "podman"
        };
        let task = crate::adapters::spawn_log_follower_task(
            bin.to_string(),
            args,
            service_id.to_string(),
            label,
        );

        self.log_tasks.insert(container_id.to_string(), task);
    }

    fn abort_log_stream(&self, service_id: &str, handle: &str) {
        if let Some((_, task)) = self.log_tasks.remove(handle) {
            task.abort();
        }
        if let Some((_, prev_handle)) = self.service_handles.remove(service_id) {
            if let Some((_, task)) = self.log_tasks.remove(&prev_handle) {
                task.abort();
            }
            if prev_handle != handle {
                self.shutdown_timeouts.remove(&prev_handle);
            }
        }
        if let Some((_, task)) = self.log_tasks.remove(service_id) {
            task.abort();
        }
    }

    async fn cleanup_stale_container(&self, name_or_handle: &str) {
        let Some(bin) = self.bin() else {
            return;
        };
        let mut cmd = Command::new(bin);
        cmd.kill_on_drop(true);
        cmd.args(["rm", "-f", name_or_handle]);
        cmd.stdout(Stdio::null());
        cmd.stderr(Stdio::null());
        let _ = timeout(Duration::from_secs(FORCE_KILL_CONFIRM_SECS), cmd.status()).await;
    }

    async fn ensure_networks_exist(
        &self,
        id: &str,
        networks: &[String],
        startup_timeout_secs: u32,
    ) -> Result<(), AdapterError> {
        let bin = self.start_bin(id)?;
        let is_docker = is_docker_engine(bin);
        let deadline = Duration::from_secs(u64::from(startup_timeout_secs));
        for net in networks {
            if is_docker
                && let Ok(inspect_out) =
                    run_command_output(bin, &["network", "inspect", net.as_str()], deadline).await
                && inspect_out.status.success()
            {
                continue;
            }
            let create_args: Vec<&str> = if is_docker {
                vec!["network", "create", net.as_str()]
            } else {
                vec!["network", "create", "--ignore", net.as_str()]
            };
            let output = run_command_output(bin, &create_args, deadline)
                .await
                .map_err(|err| match err {
                    CommandError::Io(e) => AdapterError::StartFailed {
                        id: id.to_string(),
                        reason: format!("Failed to create container network '{net}': {e}"),
                    },
                    CommandError::TimedOut => AdapterError::StartFailed {
                        id: id.to_string(),
                        reason: format!(
                            "{bin} network create '{net}' timed out after {startup_timeout_secs}s"
                        ),
                    },
                })?;
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                if is_docker && stderr.to_ascii_lowercase().contains("already exists") {
                    continue;
                }
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("{bin} network create '{net}' failed: {}", stderr.trim()),
                });
            }
        }
        Ok(())
    }

    async fn confirm_stopped(&self, handle: &str, confirm_window: Duration) -> bool {
        let deadline = Instant::now() + confirm_window;
        loop {
            if matches!(
                self.observe(handle).await,
                RuntimeObservation::Stopped { .. }
            ) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for ContainerAdapter {
    fn drop(&mut self) {
        for entry in &self.log_tasks {
            entry.value().abort();
        }
    }
}

fn command_in_path(cmd: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|dir| dir.join(cmd).is_file()))
}

fn resolve_engine_bin(
    configured_runtime: Option<&str>,
    has_podman: bool,
    has_docker: bool,
) -> Option<&'static str> {
    if let Some(runtime) = configured_runtime {
        return match runtime.trim().to_ascii_lowercase().as_str() {
            "podman" => Some("podman"),
            "docker" => Some("docker"),
            _ => None,
        };
    }
    if has_podman {
        Some("podman")
    } else if has_docker {
        Some("docker")
    } else {
        None
    }
}

/// Return whether the configured container engine binary targets a Docker CLI rather than Podman.
#[must_use]
pub fn is_docker_engine(bin: &str) -> bool {
    std::path::Path::new(bin).file_name().is_some_and(|name| {
        name.to_string_lossy()
            .to_ascii_lowercase()
            .contains("docker")
    })
}

/// Validate that a service identifier contains only safe alphanumeric characters, dashes, and underscores (`1..=64` bytes).
pub fn is_valid_service_id(id: &str) -> bool {
    if id.is_empty() || id.len() > 64 || id.starts_with('-') {
        return false;
    }
    id.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// Validate that a container handle (ID or name) contains only safe characters.
#[must_use]
pub fn is_valid_container_handle(handle: &str) -> bool {
    if handle.is_empty() || handle.starts_with('-') || handle.len() > 128 {
        return false;
    }
    handle
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
}

/// Validate that a host volume mount path does not target sensitive system directories or attempt path traversal.
#[must_use]
pub fn is_safe_volume_mount(vol: &str) -> bool {
    use std::path::{Component, Path};

    if vol.is_empty() || vol.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }

    let parts: Vec<&str> = vol.split(':').collect();
    let (host_raw, container_raw, mode_opt) = match parts.as_slice() {
        [h, c] => (*h, *c, None),
        [h, c, m] => (*h, *c, Some(*m)),
        _ => return false,
    };

    if let Some(mode_str) = mode_opt {
        if mode_str.is_empty() {
            return false;
        }
        let valid_modes = [
            "ro", "rw", "z", "Z", "shared", "slave", "private", "rshared", "rslave", "rprivate",
            "U",
        ];
        if !mode_str.split(',').all(|opt| valid_modes.contains(&opt)) {
            return false;
        }
    }

    if !container_raw.starts_with('/') {
        return false;
    }
    let mut container_normals = 0usize;
    for comp in Path::new(container_raw).components() {
        match comp {
            Component::RootDir => {}
            Component::Normal(seg) if !seg.is_empty() => container_normals += 1,
            _ => return false,
        }
    }
    if container_normals == 0 {
        return false;
    }

    if host_raw.starts_with('/') {
        let mut normal_segments = Vec::new();
        for comp in Path::new(host_raw).components() {
            match comp {
                Component::RootDir => {}
                Component::Normal(seg) => {
                    let Some(s) = seg.to_str() else {
                        return false;
                    };
                    if s.is_empty() {
                        return false;
                    }
                    normal_segments.push(s);
                }
                _ => return false,
            }
        }
        if normal_segments.is_empty() {
            return false;
        }

        if normal_segments.iter().any(|seg| {
            seg.eq_ignore_ascii_case("docker.sock") || seg.eq_ignore_ascii_case("podman.sock")
        }) {
            return false;
        }

        let normalized = format!("/{}", normal_segments.join("/"));
        let forbidden_prefixes = [
            "/etc", "/proc", "/sys", "/dev", "/boot", "/root", "/var/run", "/run", "/usr", "/bin",
            "/sbin", "/lib", "/lib64",
        ];

        for forbidden in forbidden_prefixes {
            if normalized == forbidden || normalized.starts_with(&format!("{forbidden}/")) {
                return false;
            }
        }
        true
    } else {
        let mut chars = host_raw.chars();
        let Some(first) = chars.next() else {
            return false;
        };
        if !first.is_ascii_alphanumeric() || host_raw.contains("..") {
            return false;
        }
        chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    }
}

/// Validate container port mapping syntax (`[host_ip:]host_port:container_port[/tcp|/udp]`).
#[must_use]
pub fn is_valid_port_mapping(port_spec: &str) -> bool {
    let trimmed = port_spec.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') || trimmed.chars().any(char::is_whitespace) {
        return false;
    }

    let base = match trimmed.split_once('/') {
        Some((ports_part, "tcp" | "udp")) => ports_part,
        Some(_) => return false,
        None => trimmed,
    };

    let parts: Vec<&str> = base.split(':').collect();
    match parts.as_slice() {
        [host_port, container_port] => {
            host_port.parse::<u16>().is_ok_and(|p| p > 0)
                && container_port.parse::<u16>().is_ok_and(|p| p > 0)
        }
        [host_ip, host_port, container_port] => {
            !host_ip.is_empty()
                && host_ip.parse::<std::net::IpAddr>().is_ok()
                && host_port.parse::<u16>().is_ok_and(|p| p > 0)
                && container_port.parse::<u16>().is_ok_and(|p| p > 0)
        }
        _ => false,
    }
}

/// Return `true` only when container engine stderr explicitly confirms the target container does not exist.
#[must_use]
pub fn is_container_not_found_stderr(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("no such container")
        || lower.contains("no container with name or id")
        || lower.contains("no container with id")
        || lower.contains("no such object")
}

/// Helper to parse container inspect stdout output (`{{.State.Running}} {{.State.ExitCode}} [{{.State.Health.Status}}]`).
#[must_use]
pub fn parse_inspect_output(stdout: &str, handle: &str) -> RuntimeObservation {
    let parts: Vec<&str> = stdout.split_whitespace().collect();
    match parts.first().copied() {
        Some("true") => {
            let health = parts.get(2).copied().unwrap_or("");
            match health {
                "starting" => RuntimeObservation::Starting {
                    handle: handle.to_string(),
                },
                "unhealthy" => RuntimeObservation::Unhealthy {
                    handle: handle.to_string(),
                    reason: "container healthcheck reported unhealthy".to_string(),
                },
                _ => RuntimeObservation::Running {
                    handle: handle.to_string(),
                },
            }
        }
        Some("false") => {
            let exit_code = parts.get(1).and_then(|s| s.parse::<i32>().ok());
            RuntimeObservation::Stopped { exit_code }
        }
        _ => RuntimeObservation::Unknown,
    }
}

/// Classify a `podman inspect` command outcome into a [`RuntimeObservation`].
#[must_use]
pub fn classify_inspect_result(
    status_success: bool,
    stdout: &str,
    stderr: &str,
    handle: &str,
) -> RuntimeObservation {
    if status_success {
        parse_inspect_output(stdout, handle)
    } else if is_container_not_found_stderr(stderr) {
        RuntimeObservation::Stopped { exit_code: None }
    } else {
        RuntimeObservation::Unknown
    }
}

/// Helper struct for constructing container Command-Line Interface (CLI) argument vectors.
#[derive(Debug, Default)]
pub struct ContainerCommandBuilder;

impl ContainerCommandBuilder {
    /// Build argument vector for `podman run` command.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError::StartFailed` if any option is invalid or unsafe.
    pub fn build_run_args<'a>(
        id: &'a str,
        reference: &'a str,
        options: &AdapterOptions<'a>,
    ) -> Result<Vec<String>, AdapterError> {
        Self::build_run_args_for_engine(id, reference, options, false)
    }

    /// Build argument vector for `podman run` or `docker run`.
    ///
    /// # Errors
    ///
    /// Returns `AdapterError::StartFailed` if any option is invalid or unsafe.
    #[allow(clippy::too_many_lines)]
    pub fn build_run_args_for_engine<'a>(
        id: &'a str,
        reference: &'a str,
        options: &AdapterOptions<'a>,
        is_docker: bool,
    ) -> Result<Vec<String>, AdapterError> {
        if !is_valid_service_id(id) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid service identifier '{id}'"),
            });
        }

        if reference.trim().is_empty()
            || reference.starts_with('-')
            || reference.chars().any(char::is_whitespace)
        {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid container image reference '{reference}'"),
            });
        }

        let mut args = vec!["run".to_string(), "-d".to_string()];
        if !is_docker {
            args.push("--replace".to_string());
        }
        args.push("--name".to_string());
        args.push(id.to_string());

        if options.network_mode.is_some() && !options.networks.is_empty() {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: "Cannot specify both network_mode and resources.networks".to_string(),
            });
        }

        if let Some(net_mode) = options.network_mode {
            if net_mode.trim().is_empty()
                || net_mode.starts_with('-')
                || net_mode.chars().any(char::is_whitespace)
            {
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: "Invalid network_mode option".to_string(),
                });
            }
            args.push("--network".to_string());
            args.push(net_mode.to_string());
        }

        for net in options.networks {
            if net.trim().is_empty() || net.starts_with('-') || net.chars().any(char::is_whitespace)
            {
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("Invalid network '{net}'"),
                });
            }
            args.push(format!("--network={net}"));
        }

        if let Some(cpu) = options.cpu {
            if cpu.trim().is_empty() || cpu.starts_with('-') || cpu.chars().any(char::is_whitespace)
            {
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("Invalid CPU resource value '{cpu}'"),
                });
            }
            args.push(format!("--cpus={cpu}"));
        }

        if let Some(memory) = options.memory {
            if memory.trim().is_empty()
                || memory.starts_with('-')
                || memory.chars().any(char::is_whitespace)
            {
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("Invalid memory resource value '{memory}'"),
                });
            }
            args.push(format!("--memory={memory}"));
        }

        let extra_ep_args = match options.entrypoint {
            Some([first, rest @ ..]) => {
                if first.trim().is_empty() {
                    return Err(AdapterError::StartFailed {
                        id: id.to_string(),
                        reason: "Container entrypoint executable cannot be empty".to_string(),
                    });
                }
                args.push("--entrypoint".to_string());
                args.push(first.clone());
                rest
            }
            _ => &[][..],
        };

        if let Some(ports) = options.ports {
            for port in ports {
                if !is_valid_port_mapping(port) {
                    return Err(AdapterError::StartFailed {
                        id: id.to_string(),
                        reason: format!("Invalid port mapping '{port}'"),
                    });
                }
                args.push("-p".to_string());
                args.push(port.clone());
            }
        }

        if let Some(vols) = options.volumes {
            let selinux_active = std::path::Path::new("/sys/fs/selinux/enforce").exists();
            for vol in vols {
                if !is_safe_volume_mount(vol) {
                    return Err(AdapterError::StartFailed {
                        id: id.to_string(),
                        reason: format!("Unsafe or invalid volume mount '{vol}'"),
                    });
                }
                let normalized_vol = if is_docker {
                    normalize_docker_volume_options(vol, !selinux_active)
                } else {
                    vol.clone()
                };
                args.push("-v".to_string());
                args.push(normalized_vol);
            }
        }

        crate::adapters::validate_env_vars(id, options.env, true)?;
        if let Some(envs) = options.env {
            for env in envs {
                args.push("-e".to_string());
                args.push(env.clone());
            }
        }

        args.push(reference.to_string());

        for arg in extra_ep_args {
            args.push(arg.clone());
        }

        if let Some(cmd) = options.command {
            for arg in cmd {
                args.push(arg.clone());
            }
        }

        Ok(args)
    }
}

fn normalize_docker_volume_options(vol: &str, strip_selinux_labels: bool) -> String {
    let parts: Vec<&str> = vol.split(':').collect();
    let [host_part, container_part, mode_part] = parts.as_slice() else {
        return vol.to_string();
    };
    let filtered: Vec<&str> = mode_part
        .split(',')
        .filter(|opt| *opt != "U" && !(strip_selinux_labels && matches!(*opt, "z" | "Z")))
        .collect();
    if filtered.is_empty() {
        format!("{host_part}:{container_part}")
    } else {
        format!("{host_part}:{container_part}:{}", filtered.join(","))
    }
}

#[async_trait]
impl RuntimeAdapter for ContainerAdapter {
    async fn start(
        &self,
        id: &str,
        reference: &str,
        options: AdapterOptions<'_>,
    ) -> Result<String, AdapterError> {
        let bin = self.start_bin(id)?;
        let is_docker = is_docker_engine(bin);
        let args =
            ContainerCommandBuilder::build_run_args_for_engine(id, reference, &options, is_docker)?;
        info!(
            service = id,
            engine = %bin,
            image = reference,
            "Starting container"
        );

        let startup_timeout_secs = options.startup_timeout_seconds.max(1);
        self.ensure_networks_exist(id, options.networks, startup_timeout_secs)
            .await?;

        if is_docker {
            self.cleanup_stale_container(id).await;
        }

        let output = match run_command_output(
            bin,
            &args,
            Duration::from_secs(u64::from(startup_timeout_secs)),
        )
        .await
        {
            Ok(out) => out,
            Err(CommandError::Io(e)) => {
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: e.to_string(),
                });
            }
            Err(CommandError::TimedOut) => {
                self.cleanup_stale_container(id).await;
                return Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("{bin} run timed out after {startup_timeout_secs}s"),
                });
            }
        };

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: stderr.trim().to_string(),
            });
        }

        let container_id = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !is_valid_container_handle(&container_id) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!(
                    "{bin} run succeeded but returned an invalid container handle '{container_id}'"
                ),
            });
        }

        let timeout_secs = options.shutdown_timeout_seconds.max(1);
        self.shutdown_timeouts
            .insert(container_id.clone(), timeout_secs);
        self.shutdown_timeouts.insert(id.to_string(), timeout_secs);
        self.start_log_stream(id, &container_id);
        Ok(container_id)
    }

    async fn stop(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
        let timeout_secs = self
            .shutdown_timeouts
            .get(handle)
            .or_else(|| self.shutdown_timeouts.get(id))
            .map_or(10, |entry| *entry.value());
        self.stop_with_timeout(id, handle, timeout_secs).await
    }

    async fn stop_with_timeout(
        &self,
        id: &str,
        handle: &str,
        shutdown_timeout_seconds: u32,
    ) -> Result<(), AdapterError> {
        if !is_valid_container_handle(handle) {
            return Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!("Invalid container handle '{handle}'"),
            });
        }

        self.abort_log_stream(id, handle);

        let timeout_secs = shutdown_timeout_seconds.max(1);
        let timeout_str = timeout_secs.to_string();
        let bin = self.stop_bin(id)?;
        info!(
            service = id,
            engine = %bin,
            container_id = handle,
            shutdown_timeout_seconds = timeout_secs,
            "Stopping container"
        );

        let stop_deadline = Duration::from_secs(u64::from(timeout_secs) + FORCE_KILL_CONFIRM_SECS);
        match run_command_output(bin, &["stop", "-t", &timeout_str, handle], stop_deadline).await {
            Ok(output) if output.status.success() => {
                self.shutdown_timeouts.remove(handle);
                self.shutdown_timeouts.remove(id);
                return Ok(());
            }
            Ok(output) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                if is_container_not_found_stderr(&stderr) {
                    self.shutdown_timeouts.remove(handle);
                    self.shutdown_timeouts.remove(id);
                    return Ok(());
                }
                warn!(
                    service = id,
                    engine = %bin,
                    container_id = handle,
                    stderr = %stderr.trim(),
                    "container stop returned non-zero; escalating to kill --signal=SIGKILL"
                );
            }
            Err(CommandError::Io(e)) => {
                return Err(AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: e.to_string(),
                });
            }
            Err(CommandError::TimedOut) => {
                warn!(
                    service = id,
                    engine = %bin,
                    container_id = handle,
                    shutdown_timeout_seconds = timeout_secs,
                    "container stop timed out; escalating to kill --signal=SIGKILL"
                );
            }
        }

        if let Ok(kill_out) = run_command_output(
            bin,
            &["kill", "--signal=SIGKILL", handle],
            Duration::from_secs(FORCE_KILL_CONFIRM_SECS),
        )
        .await
            && !kill_out.status.success()
        {
            let stderr = String::from_utf8_lossy(&kill_out.stderr);
            if is_container_not_found_stderr(&stderr) {
                self.shutdown_timeouts.remove(handle);
                self.shutdown_timeouts.remove(id);
                return Ok(());
            }
        }

        let stopped = self
            .confirm_stopped(handle, Duration::from_secs(FORCE_KILL_CONFIRM_SECS))
            .await;
        self.shutdown_timeouts.remove(handle);
        self.shutdown_timeouts.remove(id);
        if stopped {
            Ok(())
        } else {
            Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!(
                    "Container '{handle}' did not terminate within {FORCE_KILL_CONFIRM_SECS}s after SIGKILL escalation"
                ),
            })
        }
    }

    async fn remove(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
        if !is_valid_container_handle(handle) {
            return Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!("Invalid container handle '{handle}'"),
            });
        }

        self.abort_log_stream(id, handle);
        self.shutdown_timeouts.remove(handle);
        self.shutdown_timeouts.remove(id);

        let bin = self.stop_bin(id)?;
        info!(
            service = id,
            engine = %bin,
            container_id = handle,
            "Removing container"
        );

        let output = run_command_output(bin, &["rm", "-f", handle], Duration::from_secs(10))
            .await
            .map_err(|err| match err {
                CommandError::TimedOut => AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: format!("Timed out removing container '{handle}'"),
                },
                CommandError::Io(e) => AdapterError::StopFailed {
                    id: id.to_string(),
                    reason: e.to_string(),
                },
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            if is_container_not_found_stderr(&stderr) {
                return Ok(());
            }
            return Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: stderr.trim().to_string(),
            });
        }

        Ok(())
    }

    async fn observe(&self, handle: &str) -> RuntimeObservation {
        if !is_valid_container_handle(handle) {
            return RuntimeObservation::Unknown;
        }

        let Some(bin) = self.bin() else {
            return RuntimeObservation::Unknown;
        };
        match run_command_output(
            bin,
            &[
                "inspect",
                "--format",
                "{{.State.Running}} {{.State.ExitCode}}{{if .State.Health}} {{.State.Health.Status}}{{end}}",
                handle,
            ],
            Duration::from_secs(OBSERVE_TIMEOUT_SECS),
        )
        .await
        {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                let stderr = String::from_utf8_lossy(&out.stderr);
                classify_inspect_result(out.status.success(), &stdout, &stderr, handle)
            }
            Err(_) => RuntimeObservation::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn container_runtime_available(adapter: &ContainerAdapter) -> bool {
        let Some(bin) = adapter.bin() else {
            return false;
        };
        Command::new(bin)
            .arg("--version")
            .output()
            .await
            .is_ok_and(|out| out.status.success())
    }

    #[test]
    fn builds_podman_run_args_correctly() {
        let cmd = vec!["sleep".to_string(), "10".to_string()];
        let vols = vec!["/opt/data:/data".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            volumes: Some(&vols),
            network_mode: Some("host"),
            cpu: Some("1.5"),
            memory: Some("512Mi"),
            ..Default::default()
        };

        let args = ContainerCommandBuilder::build_run_args(
            "demo-svc",
            "quay.io/almalinuxorg/almalinux:10.2-20261114",
            &opts,
        )
        .unwrap();
        assert_eq!(args[0], "run");
        assert_eq!(args[1], "-d");
        assert_eq!(args[3], "--name");
        assert_eq!(args[4], "demo-svc");
        assert!(args.contains(&"--network".to_string()));
        assert!(args.contains(&"host".to_string()));
        assert!(args.contains(&"--cpus=1.5".to_string()));
        assert!(args.contains(&"--memory=512Mi".to_string()));
        assert!(args.contains(&"/opt/data:/data".to_string()));
    }

    #[test]
    fn builds_podman_run_args_with_networks_and_rejects_unsafe_mounts_or_ports() {
        let image = "quay.io/almalinuxorg/almalinux:10.2-20261114";
        let nets = vec!["asb".to_string(), "abb".to_string()];
        let ep = vec!["/usr/local/bin/app".to_string(), "--ep-flag".to_string()];
        let cmd = vec!["--cmd-flag".to_string()];
        let opts = AdapterOptions {
            entrypoint: Some(&ep),
            command: Some(&cmd),
            networks: &nets,
            ..Default::default()
        };
        let args = ContainerCommandBuilder::build_run_args("demo-svc", image, &opts).unwrap();
        assert!(args.contains(&"--network=asb".to_string()));
        assert!(args.contains(&"--network=abb".to_string()));
        let img_idx = args.iter().position(|a| a == image).unwrap();
        assert_eq!(args[img_idx + 1], "--ep-flag");
        assert_eq!(args[img_idx + 2], "--cmd-flag");

        let unsafe_vols = vec!["/etc:/etc".to_string()];
        let bad_vol_opts = AdapterOptions {
            volumes: Some(&unsafe_vols),
            ..Default::default()
        };
        assert!(matches!(
            ContainerCommandBuilder::build_run_args("demo-svc", image, &bad_vol_opts),
            Err(AdapterError::StartFailed { .. })
        ));

        let bad_ports = vec!["8080".to_string()];
        let bad_port_opts = AdapterOptions {
            ports: Some(&bad_ports),
            ..Default::default()
        };
        assert!(matches!(
            ContainerCommandBuilder::build_run_args("demo-svc", image, &bad_port_opts),
            Err(AdapterError::StartFailed { .. })
        ));
    }

    #[test]
    fn validates_service_id_format() {
        assert!(is_valid_service_id("valid-service-123"));
        assert!(is_valid_service_id("service_controller"));
        assert!(!is_valid_service_id("--privileged"));
        assert!(!is_valid_service_id("bad id"));
        assert!(!is_valid_service_id("../etc"));
        assert!(!is_valid_service_id(""));

        assert!(is_valid_container_handle(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        ));
        assert!(is_valid_container_handle("demo-svc_1.0"));
        assert!(!is_valid_container_handle("-flag-inject"));
        assert!(!is_valid_container_handle("container with spaces"));
        assert!(!is_valid_container_handle("container;rm"));
    }

    #[test]
    fn validates_safe_volume_mounts() {
        assert!(is_safe_volume_mount("/var/log/app:/app/logs"));
        assert!(is_safe_volume_mount("/opt/data:/data:ro"));
        assert!(is_safe_volume_mount("backend-sockets:/sockets"));
        assert!(!is_safe_volume_mount("/:/host:rw"));
        assert!(!is_safe_volume_mount("/etc:/etc:ro"));
        assert!(!is_safe_volume_mount("//etc/shadow:/mnt"));
        assert!(!is_safe_volume_mount("/etc/./shadow:/mnt"));
        assert!(!is_safe_volume_mount("etc/shadow:/mnt"));
        assert!(!is_safe_volume_mount("./etc:/mnt"));
        assert!(!is_safe_volume_mount("/opt/data:/data:ro:extra"));
        assert!(!is_safe_volume_mount("/opt/data:/data:invalidmode"));
        assert!(!is_safe_volume_mount("/opt/data:/"));
        assert!(!is_safe_volume_mount("/var/run/podman.sock:/sock"));
        assert!(!is_safe_volume_mount("/tmp/podman.sock:/sock"));
        assert!(!is_safe_volume_mount("/opt/docker.sock:/sock"));
        assert!(!is_safe_volume_mount("/data/../etc/passwd:/out"));
    }

    #[test]
    fn parses_and_classifies_inspect_outputs_truthfully() {
        let obs_running = parse_inspect_output("true 0\n", "container-123");
        assert_eq!(
            obs_running,
            RuntimeObservation::Running {
                handle: "container-123".to_string()
            }
        );

        let obs_healthy = parse_inspect_output("true 0 healthy\n", "container-123");
        assert_eq!(
            obs_healthy,
            RuntimeObservation::Running {
                handle: "container-123".to_string()
            }
        );

        let obs_starting = parse_inspect_output("true 0 starting\n", "container-123");
        assert_eq!(
            obs_starting,
            RuntimeObservation::Starting {
                handle: "container-123".to_string()
            }
        );

        let obs_unhealthy = parse_inspect_output("true 0 unhealthy\n", "container-123");
        assert_eq!(
            obs_unhealthy,
            RuntimeObservation::Unhealthy {
                handle: "container-123".to_string(),
                reason: "container healthcheck reported unhealthy".to_string(),
            }
        );

        let docker_args = ContainerCommandBuilder::build_run_args_for_engine(
            "demo-svc",
            "alpine:latest",
            &AdapterOptions {
                volumes: Some(&["tiledata:/tiledata:ro,Z".to_string()]),
                ..Default::default()
            },
            true,
        )
        .expect("docker args");
        assert!(!docker_args.iter().any(|a| a == "--replace"));
        assert!(
            docker_args
                .iter()
                .any(|a| a.starts_with("tiledata:/tiledata:ro"))
        );

        let obs_stopped = parse_inspect_output("false 137\n", "container-123");
        assert_eq!(
            obs_stopped,
            RuntimeObservation::Stopped {
                exit_code: Some(137)
            }
        );

        let obs_no_code = parse_inspect_output("false\n", "container-123");
        assert_eq!(obs_no_code, RuntimeObservation::Stopped { exit_code: None });

        let obs_empty = parse_inspect_output("\n", "container-123");
        assert_eq!(obs_empty, RuntimeObservation::Unknown);

        let obs_malformed = parse_inspect_output("unexpected output\n", "container-123");
        assert_eq!(obs_malformed, RuntimeObservation::Unknown);

        assert_eq!(
            classify_inspect_result(
                false,
                "",
                "Error: no such container: container-123\n",
                "container-123"
            ),
            RuntimeObservation::Stopped { exit_code: None }
        );
        assert_eq!(
            classify_inspect_result(
                false,
                "",
                "Error: no container with name or ID \"container-123\" found\n",
                "container-123"
            ),
            RuntimeObservation::Stopped { exit_code: None }
        );
        assert_eq!(
            classify_inspect_result(
                false,
                "",
                "Error: cannot connect to Podman socket: connection refused\n",
                "container-123"
            ),
            RuntimeObservation::Unknown
        );
        assert_eq!(
            classify_inspect_result(false, "", "Error: database locked\n", "container-123"),
            RuntimeObservation::Unknown
        );
    }

    #[test]
    fn build_run_args_rejects_dash_network_mode() {
        let opts = AdapterOptions {
            network_mode: Some("--host-override"),
            ..Default::default()
        };
        let res = ContainerCommandBuilder::build_run_args("demo-svc", "alpine", &opts);
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));
    }

    #[test]
    fn validates_forbidden_system_volume_mounts() {
        let forbidden_paths = [
            "/etc/shadow:/etc/shadow",
            "/proc:/proc",
            "/sys:/sys",
            "/dev:/dev",
            "/boot:/boot",
            "/root:/root",
            "/var/run/podman.sock:/sock",
            "/run/user/1000:/run",
            "/usr/bin/python3:/bin/python3",
            "/bin/bash:/bin/bash",
            "/sbin/init:/sbin/init",
            "/lib/modules:/lib/modules",
            "/lib64:/lib64",
        ];

        for path in forbidden_paths {
            assert!(
                !is_safe_volume_mount(path),
                "Path '{path}' should be rejected as an unsafe volume mount"
            );
        }
    }

    #[tokio::test]
    async fn container_adapter_lifecycle_test() {
        let adapter = ContainerAdapter::new(None);
        if !container_runtime_available(&adapter).await {
            tracing::info!("Container runtime CLI not found, skipping integration test");
            return;
        }

        let service_id = "service-controller-test-container";
        let image = "quay.io/almalinuxorg/almalinux:10.2-20261114";

        let cmd = vec!["sleep".to_string(), "10".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };
        let handle = match adapter.start(service_id, image, opts).await {
            Ok(h) => h,
            Err(e) => {
                tracing::info!(error = %e, "Failed to start podman container, skipping test");
                return;
            }
        };

        assert!(!handle.is_empty());

        let obs = adapter.observe(&handle).await;
        assert!(matches!(obs, RuntimeObservation::Running { .. }));

        adapter
            .stop(service_id, &handle)
            .await
            .expect("should stop container");

        let obs_stopped = adapter.observe(&handle).await;
        assert!(matches!(obs_stopped, RuntimeObservation::Stopped { .. }));

        adapter
            .remove(service_id, &handle)
            .await
            .expect("should remove container");
    }

    #[tokio::test]
    async fn executes_observe_and_stop_escalation_against_podman_cli() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let killed_flag = dir.path().join("killed");
        let mode_file = dir.path().join("inspect_mode");
        let script_path = dir.path().join("fake-podman.sh");

        let script = format!(
            "#!/bin/sh\ncase \"$1\" in\n  run)\n    echo \"cid-${{RANDOM:-1}}\"\n    exit 0\n    ;;\n  logs)\n    sleep 30\n    ;;\n  inspect)\n    mode=$(cat \"{}\" 2>/dev/null || echo \"running\")\n    if [ \"$mode\" = \"socket_err\" ]; then\n      echo \"Error: cannot connect to Podman socket\" >&2\n      exit 125\n    elif [ -f \"{}\" ] || [ \"$mode\" = \"missing\" ]; then\n      echo \"Error: no such container\" >&2\n      exit 125\n    else\n      echo \"true 0\"\n      exit 0\n    fi\n    ;;\n  stop)\n    echo \"Error: stop timed out\" >&2\n    exit 125\n    ;;\n  kill)\n    touch \"{}\"\n    exit 0\n    ;;\n  rm)\n    exit 0\n    ;;\nesac\n",
            mode_file.display(),
            killed_flag.display(),
            killed_flag.display(),
        );
        std::fs::write(&script_path, script).expect("write fake podman");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake podman");

        let adapter = ContainerAdapter::with_engine_bin(script_path.to_string_lossy().to_string());
        let h1 = adapter
            .start(
                "demo-svc",
                "quay.io/almalinuxorg/almalinux:10.2-20261114",
                AdapterOptions::default(),
            )
            .await
            .expect("start 1");
        let h2 = adapter
            .start(
                "demo-svc",
                "quay.io/almalinuxorg/almalinux:10.2-20261114",
                AdapterOptions::default(),
            )
            .await
            .expect("start 2");
        assert!(!adapter.log_tasks.contains_key(&h1));
        assert!(!adapter.shutdown_timeouts.contains_key(&h1));
        assert!(adapter.log_tasks.contains_key(&h2));

        std::fs::write(&mode_file, "socket_err").unwrap();
        assert_eq!(adapter.observe(&h2).await, RuntimeObservation::Unknown);

        std::fs::write(&mode_file, "running").unwrap();
        adapter
            .stop_with_timeout("demo-svc", &h2, 1)
            .await
            .expect("should escalate to podman kill and confirm stop");
        assert!(killed_flag.exists());
        assert_eq!(
            adapter.observe(&h2).await,
            RuntimeObservation::Stopped { exit_code: None }
        );
    }

    #[test]
    fn resolves_container_runtime_precedence_without_hardcoded_fallback() {
        assert_eq!(
            resolve_engine_bin(Some("docker"), true, true),
            Some("docker")
        );
        assert_eq!(
            resolve_engine_bin(Some("podman"), false, true),
            Some("podman")
        );
        assert_eq!(resolve_engine_bin(None, true, true), Some("podman"));
        assert_eq!(resolve_engine_bin(None, false, true), Some("docker"));
        assert_eq!(resolve_engine_bin(None, false, false), None);
    }

    #[tokio::test]
    async fn start_fails_clearly_when_no_container_runtime_available() {
        let adapter = ContainerAdapter::default();
        let res = adapter
            .start("demo-svc", "alpine:latest", AdapterOptions::default())
            .await;
        assert!(matches!(
            res,
            Err(AdapterError::StartFailed { ref reason, .. })
                if reason.contains("No container runtime found")
        ));
    }

    #[test]
    fn normalize_docker_volume_options_always_strips_u_and_handles_selinux() {
        assert_eq!(
            normalize_docker_volume_options("tiledata:/tiledata:ro,Z,U", false),
            "tiledata:/tiledata:ro,Z"
        );
        assert_eq!(
            normalize_docker_volume_options("tiledata:/tiledata:ro,Z,U", true),
            "tiledata:/tiledata:ro"
        );
        assert_eq!(
            normalize_docker_volume_options("tiledata:/tiledata:U", false),
            "tiledata:/tiledata"
        );
        assert_eq!(
            normalize_docker_volume_options("tiledata:/tiledata:z,U", true),
            "tiledata:/tiledata"
        );
    }
}
