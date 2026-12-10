//! Systemd service runtime execution adapter.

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

/// Systemd runtime execution adapter.
#[derive(Default)]
pub struct SystemdAdapter {
    journal_tasks: DashMap<String, tokio::task::JoinHandle<()>>,
    shutdown_timeouts: DashMap<String, u32>,
    systemctl_bin_override: Option<String>,
    systemd_run_bin_override: Option<String>,
    journalctl_bin_override: Option<String>,
}

impl SystemdAdapter {
    /// Create a new Systemd execution adapter.
    #[must_use]
    pub fn new() -> Self {
        Self {
            journal_tasks: DashMap::new(),
            shutdown_timeouts: DashMap::new(),
            systemctl_bin_override: None,
            systemd_run_bin_override: None,
            journalctl_bin_override: None,
        }
    }

    #[cfg(test)]
    fn with_bins(bin: impl Into<String>) -> Self {
        let b = bin.into();
        Self {
            journal_tasks: DashMap::new(),
            shutdown_timeouts: DashMap::new(),
            systemctl_bin_override: Some(b.clone()),
            systemd_run_bin_override: Some(b.clone()),
            journalctl_bin_override: Some(b),
        }
    }

    fn systemctl(&self) -> String {
        self.systemctl_bin_override
            .clone()
            .unwrap_or_else(systemctl_bin)
    }

    fn systemd_run(&self) -> String {
        self.systemd_run_bin_override
            .clone()
            .unwrap_or_else(systemd_run_bin)
    }

    fn journalctl(&self) -> String {
        self.journalctl_bin_override
            .clone()
            .unwrap_or_else(journalctl_bin)
    }

    fn start_journal_stream(&self, service_id: &str, unit_name: &str) {
        if let Some((_, old_task)) = self.journal_tasks.remove(unit_name) {
            old_task.abort();
        }

        let mut args = Vec::new();
        if is_user_mode() {
            args.push("--user".to_string());
        }
        args.extend([
            "-u".to_string(),
            unit_name.to_string(),
            "-f".to_string(),
            "-n".to_string(),
            "0".to_string(),
        ]);

        let task = crate::adapters::spawn_log_follower_task(
            self.journalctl(),
            args,
            service_id.to_string(),
            "systemd",
        );

        self.journal_tasks.insert(unit_name.to_string(), task);
    }

    async fn cleanup_stale_transient_unit(&self, unit_name: &str) {
        let bin = self.systemctl();
        let user_mode = is_user_mode();

        let mut stop_cmd = Command::new(&bin);
        stop_cmd.kill_on_drop(true);
        if user_mode {
            stop_cmd.arg("--user");
        }
        stop_cmd.args(["stop", unit_name]);
        stop_cmd.stdout(Stdio::null());
        stop_cmd.stderr(Stdio::null());
        let _ = timeout(Duration::from_secs(2), stop_cmd.status()).await;

        let mut reset_cmd = Command::new(&bin);
        reset_cmd.kill_on_drop(true);
        if user_mode {
            reset_cmd.arg("--user");
        }
        reset_cmd.args(["reset-failed", unit_name]);
        reset_cmd.stdout(Stdio::null());
        reset_cmd.stderr(Stdio::null());
        let _ = timeout(Duration::from_secs(2), reset_cmd.status()).await;
    }

    async fn confirm_unit_terminated(&self, handle: &str, confirm_window: Duration) -> bool {
        let deadline = Instant::now() + confirm_window;
        let bin = self.systemctl();
        let user_mode = is_user_mode();

        loop {
            let mut args = Vec::with_capacity(5);
            if user_mode {
                args.push("--user");
            }
            args.extend([
                "show",
                "-p",
                "ActiveState,SubState,ExecMainStatus,LoadState",
                handle,
            ]);

            if let Ok(out) =
                run_command_output(&bin, &args, Duration::from_secs(OBSERVE_TIMEOUT_SECS)).await
                && out.status.success()
            {
                let stdout = String::from_utf8_lossy(&out.stdout);
                if is_unit_fully_terminated(&stdout) {
                    return true;
                }
            }

            if Instant::now() >= deadline {
                return false;
            }
            sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for SystemdAdapter {
    fn drop(&mut self) {
        for entry in &self.journal_tasks {
            entry.value().abort();
        }
    }
}

fn systemctl_bin() -> String {
    std::env::var("SYSTEMCTL_BIN").unwrap_or_else(|_| "systemctl".to_string())
}

fn journalctl_bin() -> String {
    std::env::var("JOURNALCTL_BIN").unwrap_or_else(|_| "journalctl".to_string())
}

fn systemd_run_bin() -> String {
    std::env::var("SYSTEMD_RUN_BIN").unwrap_or_else(|_| "systemd-run".to_string())
}

fn resolve_user_mode(service_controller_mode: Option<&str>) -> bool {
    service_controller_mode.is_some_and(|v| v.eq_ignore_ascii_case("user"))
}

fn is_user_mode() -> bool {
    let sc_mode = std::env::var("SERVICE_CONTROLLER_SYSTEMD_MODE").ok();
    resolve_user_mode(sc_mode.as_deref())
}

/// Validate that a unit handle contains only safe alphanumeric characters, dashes, underscores, dots, and at-signs.
#[must_use]
pub fn is_valid_unit_name(unit: &str) -> bool {
    if unit.is_empty() || unit.starts_with('-') || unit.len() > 256 {
        return false;
    }
    unit.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' || c == '@')
}

/// Return `true` if `reference` targets an existing `.service` systemd unit rather than a transient executable.
#[must_use]
pub fn is_predefined_service_unit(reference: &str) -> bool {
    std::path::Path::new(reference)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("service"))
}

/// Compute the default unit handle for a service definition.
#[must_use]
pub fn unit_name_for(id: &str, reference: &str) -> String {
    if is_predefined_service_unit(reference) {
        reference.to_string()
    } else {
        format!("service-controller-{id}.service")
    }
}

/// Helper struct for constructing systemd Command-Line Interface (CLI) argument vectors.
#[derive(Debug, Default)]
pub struct SystemdCommandBuilder;

impl SystemdCommandBuilder {
    /// Build argument vector for `systemd-run` command.
    #[must_use]
    pub fn build_run_args(
        unit_name: &str,
        reference: &str,
        options: &AdapterOptions<'_>,
        user_mode: bool,
    ) -> Vec<String> {
        let mut args = Vec::new();
        if user_mode {
            args.push("--user".to_string());
        }

        let unit_prefix = unit_name.strip_suffix(".service").unwrap_or(unit_name);
        args.push(format!("--unit={unit_prefix}"));
        args.push("--remain-after-exit".to_string());
        args.push("--service-type=exec".to_string());

        if let Some(cpu_str) = options.cpu
            && let Ok(cores) = cpu_str.parse::<f64>()
            && cores.is_finite()
            && cores > 0.0
        {
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let quota_pct = (cores * 100.0).round() as u64;
            args.push(format!("--property=CPUQuota={quota_pct}%"));
        }

        if let Some(memory) = options.memory {
            args.push(format!("--property=MemoryMax={memory}"));
        }

        if let Some(envs) = options.env {
            for env in envs {
                args.push(format!("--setenv={env}"));
            }
        }

        let (exec_bin, extra_ep_args) = match options.entrypoint {
            Some([first, rest @ ..]) => (first.as_str(), rest),
            _ => (reference, &[][..]),
        };

        args.push("--".to_string());
        args.push(exec_bin.to_string());
        for arg in extra_ep_args {
            args.push(arg.clone());
        }

        if let Some(cmd_args) = options.command {
            for arg in cmd_args {
                args.push(arg.clone());
            }
        }

        args
    }
}

/// Helper to parse systemd show output into a `RuntimeObservation`.
#[must_use]
pub fn parse_show_output(output: &str, handle: &str) -> RuntimeObservation {
    let mut active_state = None;
    let mut sub_state = None;
    let mut exec_main_status = None;
    let mut load_state = None;

    for line in output.lines() {
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "ActiveState" => active_state = Some(v.trim()),
                "SubState" => sub_state = Some(v.trim()),
                "ExecMainStatus" => exec_main_status = v.trim().parse::<i32>().ok(),
                "LoadState" => load_state = Some(v.trim()),
                _ => {}
            }
        }
    }

    match load_state {
        Some("not-found") => return RuntimeObservation::Stopped { exit_code: None },
        Some("error" | "bad-setting" | "masked") => return RuntimeObservation::Unknown,
        _ => {}
    }

    match active_state {
        Some("active") => {
            if sub_state == Some("exited") {
                RuntimeObservation::Stopped {
                    exit_code: exec_main_status.or(Some(0)),
                }
            } else {
                RuntimeObservation::Running {
                    handle: handle.to_string(),
                }
            }
        }
        Some("activating" | "reloading") => RuntimeObservation::Running {
            handle: handle.to_string(),
        },
        Some("inactive" | "deactivating") => RuntimeObservation::Stopped {
            exit_code: exec_main_status.or(Some(0)),
        },
        Some("failed") => {
            let code = exec_main_status.filter(|&c| c != 0).unwrap_or(1);
            RuntimeObservation::Stopped {
                exit_code: Some(code),
            }
        }
        _ => RuntimeObservation::Unknown,
    }
}

/// Return `true` when `systemctl show` output confirms the unit has finished stopping
/// (`LoadState=not-found`, `ActiveState=inactive`, `ActiveState=failed`, or `ActiveState=active` + `SubState=exited`).
#[must_use]
pub fn is_unit_fully_terminated(output: &str) -> bool {
    let mut active_state = None;
    let mut sub_state = None;
    let mut load_state = None;

    for line in output.lines() {
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "ActiveState" => active_state = Some(v.trim()),
                "SubState" => sub_state = Some(v.trim()),
                "LoadState" => load_state = Some(v.trim()),
                _ => {}
            }
        }
    }

    if load_state == Some("not-found") {
        return true;
    }
    if matches!(load_state, Some("error" | "bad-setting" | "masked")) {
        return false;
    }

    match active_state {
        Some("inactive" | "failed") => true,
        Some("active") => sub_state == Some("exited"),
        _ => false,
    }
}

fn validate_systemd_options(
    id: &str,
    options: &AdapterOptions<'_>,
    is_predefined_unit: bool,
) -> Result<(), AdapterError> {
    if options.network_mode.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "network_mode is not supported by the systemd runtime adapter".to_string(),
        });
    }

    if options.ports.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "ports are not supported by the systemd runtime adapter".to_string(),
        });
    }

    if options.volumes.is_some() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "volumes are not supported by the systemd runtime adapter".to_string(),
        });
    }

    if !options.networks.is_empty() {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: "resources.networks is not supported by the systemd runtime adapter"
                .to_string(),
        });
    }

    if let Some(cpu) = options.cpu {
        let valid_cpu = cpu
            .parse::<f64>()
            .is_ok_and(|c| c.is_finite() && (0.01..=1024.0).contains(&c));
        if !valid_cpu {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid systemd CPU resource value '{cpu}'"),
            });
        }
    }

    if let Some(memory) = options.memory
        && (memory.trim().is_empty()
            || memory.starts_with('-')
            || memory.chars().any(char::is_whitespace))
    {
        return Err(AdapterError::StartFailed {
            id: id.to_string(),
            reason: format!("Invalid systemd memory resource value '{memory}'"),
        });
    }

    crate::adapters::validate_env_vars(id, options.env, true)?;

    if is_predefined_unit {
        if options.command.is_some() {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: "command arguments are not supported for predefined systemd .service units"
                    .to_string(),
            });
        }
        if options.entrypoint.is_some() {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: "entrypoint is not supported for predefined systemd .service units"
                    .to_string(),
            });
        }
        if options.env.is_some() {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: "env variables are not supported for predefined systemd .service units"
                    .to_string(),
            });
        }
        if options.cpu.is_some() || options.memory.is_some() {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: "resources.cpu and resources.memory are not supported for predefined systemd .service units".to_string(),
            });
        }
    }

    Ok(())
}

#[async_trait]
impl RuntimeAdapter for SystemdAdapter {
    async fn start(
        &self,
        id: &str,
        reference: &str,
        options: AdapterOptions<'_>,
    ) -> Result<String, AdapterError> {
        if !crate::adapters::container::is_valid_service_id(id) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid service identifier '{id}'"),
            });
        }

        let unit_name = unit_name_for(id, reference);
        if !is_valid_unit_name(&unit_name) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid systemd unit name '{unit_name}'"),
            });
        }

        let is_predefined_unit = is_predefined_service_unit(reference);
        validate_systemd_options(id, &options, is_predefined_unit)?;

        info!(
            service = id,
            unit = %unit_name,
            reference = %reference,
            "Starting systemd unit"
        );

        let startup_timeout_secs = options.startup_timeout_seconds.max(1);
        let startup_deadline = Duration::from_secs(u64::from(startup_timeout_secs));

        let output = if is_predefined_unit {
            let bin = self.systemctl();
            let mut args = Vec::new();
            if is_user_mode() {
                args.push("--user".to_string());
            }
            args.extend(["start".to_string(), unit_name.clone()]);
            run_command_output(&bin, &args, startup_deadline).await
        } else {
            self.cleanup_stale_transient_unit(&unit_name).await;

            let bin = self.systemd_run();
            let args = SystemdCommandBuilder::build_run_args(
                &unit_name,
                reference,
                &options,
                is_user_mode(),
            );
            run_command_output(&bin, &args, startup_deadline).await
        };

        match output {
            Ok(out) if out.status.success() => {
                let timeout_secs = options.shutdown_timeout_seconds.max(1);
                self.shutdown_timeouts
                    .insert(unit_name.clone(), timeout_secs);
                self.shutdown_timeouts.insert(id.to_string(), timeout_secs);
                self.start_journal_stream(id, &unit_name);
                Ok(unit_name)
            }
            Ok(out) => {
                let err_msg = String::from_utf8_lossy(&out.stderr).trim().to_string();
                Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: if err_msg.is_empty() {
                        format!("systemd command exited with status {}", out.status)
                    } else {
                        err_msg
                    },
                })
            }
            Err(CommandError::Io(e)) => Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Failed to execute systemd command: {e}"),
            }),
            Err(CommandError::TimedOut) => {
                self.cleanup_stale_transient_unit(&unit_name).await;
                Err(AdapterError::StartFailed {
                    id: id.to_string(),
                    reason: format!("systemd start timed out after {startup_timeout_secs}s"),
                })
            }
        }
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
        if !is_valid_unit_name(handle) {
            return Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!("Invalid unit handle '{handle}'"),
            });
        }

        if let Some((_, task)) = self.journal_tasks.remove(handle) {
            task.abort();
        }

        let timeout_secs = shutdown_timeout_seconds.max(1);
        info!(
            service = id,
            unit = handle,
            shutdown_timeout_seconds = timeout_secs,
            "Stopping systemd unit"
        );

        let bin = self.systemctl();
        let user_mode = is_user_mode();
        let mut stop_args = Vec::with_capacity(3);
        if user_mode {
            stop_args.push("--user");
        }
        stop_args.extend(["stop", handle]);

        let grace_duration = Duration::from_secs(u64::from(timeout_secs));
        match run_command_output(&bin, &stop_args, grace_duration).await {
            Ok(out) if out.status.success() => {
                if self
                    .confirm_unit_terminated(handle, Duration::from_secs(1))
                    .await
                {
                    self.shutdown_timeouts.remove(handle);
                    self.shutdown_timeouts.remove(id);
                    return Ok(());
                }
            }
            Ok(out) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                let lower = stderr.to_ascii_lowercase();
                if lower.contains("not loaded") || lower.contains("could not be found") {
                    self.shutdown_timeouts.remove(handle);
                    self.shutdown_timeouts.remove(id);
                    return Ok(());
                }
                warn!(
                    service = id,
                    unit = handle,
                    stderr = %stderr.trim(),
                    "systemctl stop returned non-zero; escalating to systemctl kill --signal=SIGKILL"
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
                    unit = handle,
                    shutdown_timeout_seconds = timeout_secs,
                    "systemctl stop timed out; escalating to systemctl kill --signal=SIGKILL"
                );
            }
        }

        let mut kill_args = Vec::with_capacity(4);
        if user_mode {
            kill_args.push("--user");
        }
        kill_args.extend(["kill", "--signal=SIGKILL", handle]);
        let _ = run_command_output(
            &bin,
            &kill_args,
            Duration::from_secs(FORCE_KILL_CONFIRM_SECS),
        )
        .await;

        let terminated = self
            .confirm_unit_terminated(handle, Duration::from_secs(FORCE_KILL_CONFIRM_SECS))
            .await;
        self.shutdown_timeouts.remove(handle);
        self.shutdown_timeouts.remove(id);
        if terminated {
            Ok(())
        } else {
            Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!(
                    "Systemd unit '{handle}' did not terminate within {FORCE_KILL_CONFIRM_SECS}s after SIGKILL escalation"
                ),
            })
        }
    }

    async fn remove(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
        if !is_valid_unit_name(handle) {
            return Err(AdapterError::StopFailed {
                id: id.to_string(),
                reason: format!("Invalid unit handle '{handle}'"),
            });
        }

        if let Some((_, task)) = self.journal_tasks.remove(handle) {
            task.abort();
        }
        self.shutdown_timeouts.remove(handle);
        self.shutdown_timeouts.remove(id);

        let bin = self.systemctl();
        let mut cmd = Command::new(&bin);
        cmd.kill_on_drop(true);
        if is_user_mode() {
            cmd.arg("--user");
        }
        cmd.args(["reset-failed", handle]);

        let _ = timeout(Duration::from_secs(2), cmd.output()).await;
        Ok(())
    }

    async fn observe(&self, handle: &str) -> RuntimeObservation {
        if !is_valid_unit_name(handle) {
            return RuntimeObservation::Unknown;
        }

        let bin = self.systemctl();
        let mut args = Vec::with_capacity(5);
        if is_user_mode() {
            args.push("--user");
        }
        args.extend([
            "show",
            "-p",
            "ActiveState,SubState,ExecMainStatus,LoadState",
            handle,
        ]);

        match run_command_output(&bin, &args, Duration::from_secs(OBSERVE_TIMEOUT_SECS)).await {
            Ok(out) if out.status.success() => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                parse_show_output(&stdout, handle)
            }
            _ => RuntimeObservation::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_unit_names_correctly() {
        assert!(is_valid_unit_name("service-controller-sleet.service"));
        assert!(is_valid_unit_name("my_custom_service.service"));
        assert!(is_valid_unit_name("sensor@1.service"));
        assert!(!is_valid_unit_name(""));
        assert!(!is_valid_unit_name("-invalid.service"));
        assert!(!is_valid_unit_name("service with spaces.service"));
        assert!(!is_valid_unit_name("service;rm -rf /"));
    }

    #[test]
    fn computes_unit_name_from_id_and_reference() {
        assert_eq!(unit_name_for("sleet", "sleet.service"), "sleet.service");
        assert_eq!(
            unit_name_for("rf-demod", "/opt/bin/rf-demod"),
            "service-controller-rf-demod.service"
        );
    }

    #[test]
    fn builds_systemd_run_args_correctly() {
        let envs = vec!["FOO=bar".to_string(), "BAZ=qux".to_string()];
        let ep = vec!["/bin/custom-entry".to_string(), "--extra".to_string()];
        let cmd = vec!["--arg1".to_string(), "val1".to_string()];

        let opts = AdapterOptions {
            env: Some(&envs),
            command: Some(&cmd),
            entrypoint: Some(&ep),
            cpu: Some("0.5"),
            memory: Some("256Mi"),
            ..Default::default()
        };

        let args = SystemdCommandBuilder::build_run_args(
            "service-controller-demo.service",
            "/fallback/bin",
            &opts,
            true,
        );

        assert_eq!(
            args,
            vec![
                "--user",
                "--unit=service-controller-demo",
                "--remain-after-exit",
                "--service-type=exec",
                "--property=CPUQuota=50%",
                "--property=MemoryMax=256Mi",
                "--setenv=FOO=bar",
                "--setenv=BAZ=qux",
                "--",
                "/bin/custom-entry",
                "--extra",
                "--arg1",
                "val1",
            ]
        );
    }

    #[tokio::test]
    async fn start_rejects_unsupported_systemd_options() {
        let adapter = SystemdAdapter::new();
        let vols = vec!["/opt/data:/data".to_string()];
        let res = adapter
            .start(
                "valid-id",
                "/usr/bin/sleep",
                AdapterOptions {
                    volumes: Some(&vols),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));

        let cmd = vec!["--flag".to_string()];
        let predefined_res = adapter
            .start(
                "valid-id",
                "sleet.service",
                AdapterOptions {
                    command: Some(&cmd),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(
            predefined_res,
            Err(AdapterError::StartFailed { .. })
        ));
    }

    #[test]
    fn parses_show_output_states_correctly() {
        let running_out =
            "ActiveState=active\nSubState=running\nExecMainStatus=0\nLoadState=loaded\n";
        assert_eq!(
            parse_show_output(running_out, "demo.service"),
            RuntimeObservation::Running {
                handle: "demo.service".to_string()
            }
        );
        assert!(!is_unit_fully_terminated(running_out));

        let deactivating_out =
            "ActiveState=deactivating\nSubState=stop-sigterm\nExecMainStatus=0\nLoadState=loaded\n";
        assert_eq!(
            parse_show_output(deactivating_out, "demo.service"),
            RuntimeObservation::Stopped { exit_code: Some(0) }
        );
        assert!(!is_unit_fully_terminated(deactivating_out));

        let exited_out =
            "ActiveState=active\nSubState=exited\nExecMainStatus=0\nLoadState=loaded\n";
        assert_eq!(
            parse_show_output(exited_out, "demo.service"),
            RuntimeObservation::Stopped { exit_code: Some(0) }
        );
        assert!(is_unit_fully_terminated(exited_out));

        let failed_code_out =
            "ActiveState=failed\nSubState=failed\nExecMainStatus=137\nLoadState=loaded\n";
        assert_eq!(
            parse_show_output(failed_code_out, "demo.service"),
            RuntimeObservation::Stopped {
                exit_code: Some(137)
            }
        );
        assert!(is_unit_fully_terminated(failed_code_out));

        let failed_zero_out =
            "ActiveState=failed\nSubState=failed\nExecMainStatus=0\nLoadState=loaded\n";
        assert_eq!(
            parse_show_output(failed_zero_out, "demo.service"),
            RuntimeObservation::Stopped { exit_code: Some(1) }
        );

        let not_found_out =
            "ActiveState=inactive\nSubState=dead\nExecMainStatus=0\nLoadState=not-found\n";
        assert_eq!(
            parse_show_output(not_found_out, "demo.service"),
            RuntimeObservation::Stopped { exit_code: None }
        );
        assert!(is_unit_fully_terminated(not_found_out));

        let load_error_out =
            "ActiveState=inactive\nSubState=dead\nExecMainStatus=0\nLoadState=error\n";
        assert_eq!(
            parse_show_output(load_error_out, "demo.service"),
            RuntimeObservation::Unknown
        );
        assert!(!is_unit_fully_terminated(load_error_out));

        let unknown_out = "UnexpectedState=none\n";
        assert_eq!(
            parse_show_output(unknown_out, "demo.service"),
            RuntimeObservation::Unknown
        );
    }

    #[tokio::test]
    async fn start_rejects_invalid_service_id() {
        let adapter = SystemdAdapter::new();
        let opts = AdapterOptions::default();
        let res = adapter.start("bad id!", "sleep", opts).await;
        assert!(matches!(res, Err(AdapterError::StartFailed { .. })));
    }

    #[tokio::test]
    async fn stop_rejects_invalid_unit_handle() {
        let adapter = SystemdAdapter::new();
        let res = adapter.stop("test-service", "bad unit; name").await;
        assert!(matches!(res, Err(AdapterError::StopFailed { .. })));
    }

    #[tokio::test]
    async fn observe_rejects_invalid_unit_handle() {
        let adapter = SystemdAdapter::new();
        let obs = adapter.observe("bad unit; name").await;
        assert_eq!(obs, RuntimeObservation::Unknown);
    }

    #[test]
    fn resolves_systemd_mode_precedence() {
        assert!(resolve_user_mode(Some("user")));
        assert!(resolve_user_mode(Some("USER")));
        assert!(!resolve_user_mode(Some("system")));
        assert!(!resolve_user_mode(None));
    }

    #[tokio::test]
    async fn executes_observe_and_stop_escalation_against_systemd_cli() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let killed_flag = dir.path().join("killed");
        let mode_file = dir.path().join("show_mode");
        let script_path = dir.path().join("fake-systemd.sh");

        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"--user\" ]; then shift; fi\ncase \"$1\" in\n  --unit=*)\n    rm -f \"{}\"\n    exit 0\n    ;;\n  -u)\n    sleep 30\n    ;;\n  show)\n    mode=$(cat \"{}\" 2>/dev/null || echo \"running\")\n    if [ \"$mode\" = \"dbus_err\" ]; then\n      echo \"Failed to get properties: Transport endpoint is not connected\" >&2\n      exit 1\n    elif [ -f \"{}\" ]; then\n      printf \"ActiveState=inactive\\nSubState=dead\\nExecMainStatus=0\\nLoadState=loaded\\n\"\n      exit 0\n    else\n      printf \"ActiveState=active\\nSubState=running\\nExecMainStatus=0\\nLoadState=loaded\\n\"\n      exit 0\n    fi\n    ;;\n  stop)\n    echo \"stop failed\" >&2\n    exit 1\n    ;;\n  kill)\n    touch \"{}\"\n    exit 0\n    ;;\n  reset-failed)\n    exit 0\n    ;;\nesac\n",
            killed_flag.display(),
            mode_file.display(),
            killed_flag.display(),
            killed_flag.display(),
        );
        std::fs::write(&script_path, script).expect("write fake systemd");
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod fake systemd");

        let adapter = SystemdAdapter::with_bins(script_path.to_string_lossy().to_string());
        let unit = adapter
            .start("demo-svc", "/usr/bin/sleep", AdapterOptions::default())
            .await
            .expect("should start transient systemd unit");
        assert_eq!(unit, "service-controller-demo-svc.service");

        std::fs::write(&mode_file, "dbus_err").unwrap();
        assert_eq!(adapter.observe(&unit).await, RuntimeObservation::Unknown);

        std::fs::write(&mode_file, "running").unwrap();
        adapter
            .stop_with_timeout("demo-svc", &unit, 1)
            .await
            .expect("should escalate to systemctl kill and confirm unit termination");
        assert!(killed_flag.exists());
        assert_eq!(
            adapter.observe(&unit).await,
            RuntimeObservation::Stopped { exit_code: Some(0) }
        );
    }
}
