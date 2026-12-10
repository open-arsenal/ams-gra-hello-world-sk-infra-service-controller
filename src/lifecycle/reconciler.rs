//! Periodic lifecycle reconciliation loop.

use crate::adapters::{RuntimeAdapter, RuntimeObservation};
use crate::config::{DesiredState, RuntimeType};
use crate::health::{CONTROLLER_SUBSYSTEM_LABEL, HealthEngine, subsystem_state_for_health};
use crate::registry::{ControllerState, ReadinessBasis, ServiceRegistry, ServiceState};
use dashmap::DashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;
use tokio::time::{Duration, sleep};
use tracing::{error, info, warn};

const HTTP_PROBE_TIMEOUT_SECS: u64 = 2;

async fn probe_http_endpoint(host: &str, port: u16, path: &str) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let probe_fut = async {
        let mut stream = TcpStream::connect((host, port)).await.ok()?;
        let host_header = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: {host_header}\r\nUser-Agent: service-controller\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).await.ok()?;
        let mut buf = [0u8; 256];
        let mut filled = 0usize;
        let line_len = loop {
            if let Some(pos) = buf[..filled].iter().position(|&b| b == b'\n') {
                break pos;
            }
            if filled == buf.len() {
                break filled;
            }
            let n = stream.read(&mut buf[filled..]).await.ok()?;
            if n == 0 {
                if filled == 0 {
                    return None;
                }
                break filled;
            }
            filled += n;
        };
        let status_line = std::str::from_utf8(&buf[..line_len])
            .ok()?
            .trim_end_matches('\r');
        let status_code = status_line.split_whitespace().nth(1)?.parse::<u16>().ok()?;
        Some((200..300).contains(&status_code))
    };

    tokio::time::timeout(Duration::from_secs(HTTP_PROBE_TIMEOUT_SECS), probe_fut)
        .await
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// Lifecycle reconciler that monitors and recovers failed services.
pub struct Reconciler {
    registry: Arc<ServiceRegistry>,
    health_engine: Arc<HealthEngine>,
    adapters: DashMap<String, Arc<dyn RuntimeAdapter>>,
    interval: Duration,
    max_retries: u32,
    shutdown_notify: tokio::sync::Notify,
}

impl Reconciler {
    /// Create a new reconciler loop with a target check interval.
    #[must_use]
    pub fn new(
        registry: Arc<ServiceRegistry>,
        health_engine: Arc<HealthEngine>,
        interval_seconds: u64,
    ) -> Self {
        Self {
            registry,
            health_engine,
            adapters: DashMap::new(),
            interval: Duration::from_secs(interval_seconds),
            max_retries: 5,
            shutdown_notify: tokio::sync::Notify::new(),
        }
    }

    /// Set maximum restart attempt cap before marking service permanently failed.
    #[must_use]
    pub const fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Register a runtime adapter for a specific service identifier.
    pub fn register_adapter(&self, service_id: &str, adapter: Arc<dyn RuntimeAdapter>) {
        self.adapters.insert(service_id.to_string(), adapter);
    }

    /// Signal the controller to enter `ControllerState::Draining`, cancel pending launches and retries,
    /// and wake the background reconciliation loop so it exits cleanly before service stops begin.
    pub fn request_shutdown(&self) {
        self.registry
            .set_controller_state(ControllerState::Draining);
        self.registry.cancel_pending_for_shutdown();
        self.shutdown_notify.notify_waiters();
    }

    /// Run the reconciliation loop until shutdown is requested.
    pub async fn run(&self) {
        info!("Starting service reconciliation loop");
        while !self.registry.is_shutting_down() {
            self.reconcile_once().await;
            if self.registry.is_shutting_down() {
                break;
            }
            tokio::select! {
                () = sleep(self.interval) => {}
                () = self.shutdown_notify.notified() => break,
            }
        }
    }

    /// Perform a single reconciliation pass over all registered services concurrently at the current instant.
    pub async fn reconcile_once(&self) {
        self.reconcile_at(Instant::now()).await;
    }

    /// Perform a single reconciliation pass over all registered services concurrently at `now`.
    pub async fn reconcile_at(&self, now: Instant) {
        if self.registry.is_shutting_down() {
            return;
        }

        self.normalize_desired_states().await;
        self.supervise_active_services_at(now).await;

        let max_probe_age = Duration::from_secs(crate::registry::DEFAULT_MAX_PROBE_AGE_SECS);
        let service_ids = self.registry.service_ids();
        for service_id in &service_ids {
            if let Some(rec) = self.registry.get_service(service_id) {
                self.registry.mark_probe_stale_for_generation(
                    service_id,
                    rec.launch_generation,
                    now,
                    max_probe_age,
                );
            }
            self.registry.sync_dependency_degradation(service_id, now);
            self.registry.maybe_reset_episode_restarts(service_id, now);
        }

        if !self.registry.is_shutting_down()
            && self.launch_eligible_services_at(&service_ids, now).await
        {
            for service_id in &service_ids {
                self.registry.sync_dependency_degradation(service_id, now);
            }
        }
        self.registry.update_controller_state();
    }

    async fn normalize_desired_states(&self) {
        for service_id in self.registry.service_ids() {
            let Some(record) = self.registry.get_service(&service_id) else {
                continue;
            };
            if record.desired_state == DesiredState::Stopped {
                if record.current_handle.is_some() {
                    let _ = self.stop_service(&service_id).await;
                } else if record.state != ServiceState::Stopped {
                    self.registry
                        .set_desired_state(&service_id, DesiredState::Stopped);
                }
            } else if record.state == ServiceState::Registered {
                self.registry
                    .update_state(&service_id, ServiceState::Pending);
            }
        }
    }

    async fn supervise_active_services_at(&self, now: Instant) {
        let active_services = self.registry.active_services();
        if active_services.is_empty() {
            return;
        }
        let mut observe_set = tokio::task::JoinSet::new();

        for record in active_services {
            let registry = Arc::clone(&self.registry);
            let health_engine = Arc::clone(&self.health_engine);
            let max_retries = self.max_retries;
            let adapter = self
                .adapters
                .get(&record.definition.id)
                .map(|a| a.value().clone());

            observe_set.spawn(async move {
                Self::supervise_active_service(
                    registry,
                    health_engine,
                    adapter,
                    record,
                    max_retries,
                    now,
                )
                .await;
            });
        }

        while observe_set.join_next().await.is_some() {}
    }

    async fn launch_eligible_services_at(&self, service_ids: &[String], now: Instant) -> bool {
        let mut launch_set = tokio::task::JoinSet::new();

        for service_id in service_ids {
            if !self.registry.can_launch(service_id, now) {
                continue;
            }
            let Some(record) = self.registry.get_service(service_id) else {
                continue;
            };
            let Some(adapter) = self.adapters.get(service_id).map(|a| a.value().clone()) else {
                continue;
            };

            let registry = Arc::clone(&self.registry);
            let health_engine = Arc::clone(&self.health_engine);
            let max_retries = self.max_retries;

            launch_set.spawn(async move {
                Self::launch_eligible_service(
                    registry,
                    health_engine,
                    adapter,
                    record,
                    max_retries,
                    now,
                )
                .await;
            });
        }

        let launched_any = !launch_set.is_empty();
        while launch_set.join_next().await.is_some() {}
        launched_any
    }

    /// Execute controlled shutdown (`ControllerState::Draining`), cancelling pending launches/retries
    /// and stopping active services concurrently per reverse-dependency wave.
    ///
    /// Returns `true` if all active services were stopped and cleaned up (`ControllerState::Stopped`),
    /// or `false` if any stop or removal failed (`ControllerState::Faulted`).
    pub async fn shutdown(&self, ordered_service_ids: &[String]) -> bool {
        info!("Shutting down managed services in reverse dependency waves...");
        self.request_shutdown();

        let mut had_stop_failure = false;
        let mut remaining = Vec::new();
        let mut seen = HashSet::new();

        for service_id in ordered_service_ids.iter().rev() {
            if seen.insert(service_id.clone()) {
                remaining.push(service_id.clone());
            }
        }
        for service_id in self.registry.service_ids() {
            if seen.insert(service_id.clone()) {
                remaining.push(service_id);
            }
        }

        while !remaining.is_empty() {
            let mut wave = Vec::new();
            let mut next_remaining = Vec::new();

            for candidate in &remaining {
                let has_remaining_dependent = remaining.iter().any(|other| {
                    other != candidate
                        && self.registry.get_service(other).is_some_and(|rec| {
                            rec.definition
                                .dependencies
                                .iter()
                                .any(|dep| dep == candidate)
                        })
                });
                if has_remaining_dependent {
                    next_remaining.push(candidate.clone());
                } else {
                    wave.push(candidate.clone());
                }
            }

            if wave.is_empty() {
                wave.push(next_remaining.remove(0));
            }

            let mut stop_set = tokio::task::JoinSet::new();
            for service_id in wave {
                let registry = Arc::clone(&self.registry);
                let adapter = self
                    .adapters
                    .get(&service_id)
                    .map(|entry| Arc::clone(entry.value()));
                stop_set.spawn(async move {
                    Self::stop_for_shutdown_owned(registry, adapter, &service_id).await
                });
            }
            while let Some(res) = stop_set.join_next().await {
                if !res.unwrap_or(false) {
                    had_stop_failure = true;
                }
            }

            remaining = next_remaining;
        }

        if had_stop_failure {
            self.registry.set_controller_state(ControllerState::Faulted);
        } else {
            self.registry.set_controller_state(ControllerState::Stopped);
        }

        !had_stop_failure
    }

    async fn stop_for_shutdown_owned(
        registry: Arc<ServiceRegistry>,
        adapter: Option<Arc<dyn RuntimeAdapter>>,
        service_id: &str,
    ) -> bool {
        let Some(record) = registry.get_service(service_id) else {
            return true;
        };
        if registry.active_handle(service_id).is_some() {
            Self::stop_service_inner(&registry, adapter, service_id)
                .await
                .is_ok()
        } else {
            // Only container runtimes bind a predictable name (`--name <service_id>`) before
            // `start()` returns a handle; other adapters (e.g. systemd) use distinct handle names.
            if record.state == ServiceState::Starting
                && record.definition.runtime == RuntimeType::Container
                && let Some(adapter) = adapter
            {
                let _ = adapter.remove(service_id, service_id).await;
            }
            if record.state != ServiceState::Failed {
                registry.record_stop(service_id);
            }
            true
        }
    }

    /// Stop a managed service enforcing `shutdown_timeout_seconds`.
    pub async fn stop_service(
        &self,
        service_id: &str,
    ) -> Result<(), crate::adapters::AdapterError> {
        let adapter = self
            .adapters
            .get(service_id)
            .map(|entry| Arc::clone(entry.value()));
        Self::stop_service_inner(&self.registry, adapter, service_id).await
    }

    async fn stop_service_inner(
        registry: &ServiceRegistry,
        adapter: Option<Arc<dyn RuntimeAdapter>>,
        service_id: &str,
    ) -> Result<(), crate::adapters::AdapterError> {
        let Some(record) = registry.get_service(service_id) else {
            return Ok(());
        };

        let timeout_secs = record.definition.lifecycle.shutdown_timeout_seconds;

        if let Some(handle) = record.current_handle.as_deref()
            && let Some(adapter) = adapter
        {
            registry.update_state(service_id, ServiceState::Stopping);
            info!(
                service = service_id,
                timeout_seconds = timeout_secs,
                "Stopping service with shutdown timeout enforcement"
            );

            let stop_future = async {
                let stop_res = adapter
                    .stop_with_timeout(service_id, handle, timeout_secs)
                    .await;
                let remove_res = adapter.remove(service_id, handle).await;
                stop_res.and(remove_res)
            };
            let outer_budget = Duration::from_secs(u64::from(timeout_secs) + 10);
            let stop_res = tokio::time::timeout(outer_budget, stop_future)
                .await
                .unwrap_or_else(|_| {
                    let reason = format!("Service shutdown timed out after {timeout_secs}s");
                    error!(service = service_id, %reason, "Service shutdown timed out");
                    Err(crate::adapters::AdapterError::StopFailed {
                        id: service_id.to_string(),
                        reason,
                    })
                });
            match stop_res {
                Ok(()) => {
                    registry.record_stop(service_id);
                    registry.update_controller_state();
                    Ok(())
                }
                Err(e) => {
                    registry.record_stop_failure(service_id, Some(format!("Stop failed: {e}")));
                    registry.update_controller_state();
                    Err(e)
                }
            }
        } else {
            registry.record_stop(service_id);
            registry.update_controller_state();
            Ok(())
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn supervise_active_service(
        registry: Arc<ServiceRegistry>,
        health_engine: Arc<HealthEngine>,
        adapter: Option<Arc<dyn RuntimeAdapter>>,
        record: crate::registry::ServiceRecord,
        max_retries: u32,
        now: Instant,
    ) {
        let service_id = &record.definition.id;
        let generation = record.launch_generation;

        let Some(handle) = record.current_handle.as_deref() else {
            if !record.readiness.reached_ready && record.startup_deadline.is_some_and(|d| now >= d)
            {
                let timeout_secs = record.definition.lifecycle.startup_timeout_seconds;
                let reason =
                    format!("Startup timed out after {timeout_secs}s before reaching Ready");
                error!(service = service_id, %reason, "Service startup deadline expired");
                registry.record_failure_for_generation(service_id, generation, None, Some(reason));
                let _ = registry.schedule_retry_for_generation(
                    service_id,
                    generation,
                    max_retries,
                    now,
                );
            }
            return;
        };

        let Some(adapter) = adapter else {
            return;
        };

        let obs = adapter.observe(handle).await;
        let mut reached_ready = record.readiness.reached_ready;

        match obs {
            RuntimeObservation::Unknown => {
                registry.record_observation_for_generation(
                    service_id,
                    generation,
                    RuntimeObservation::Unknown,
                    now,
                );
            }
            RuntimeObservation::Starting { .. } => {
                registry.record_observation_for_generation(service_id, generation, obs, now);
                reached_ready = false;
            }
            RuntimeObservation::Running { .. } => {
                registry.record_observation_for_generation(service_id, generation, obs, now);
                if record.readiness.basis == ReadinessBasis::HttpProbe {
                    if Self::evaluate_http_probe(&registry, &record, generation, now).await {
                        reached_ready = true;
                    }
                } else if !reached_ready {
                    registry.record_ready_for_generation(service_id, generation, now);
                    reached_ready = true;
                }
                registry.maybe_reset_episode_restarts(service_id, now);
            }
            RuntimeObservation::Unhealthy { reason, .. } => {
                error!(
                    service = service_id,
                    handle = handle,
                    reason = %reason,
                    "Container healthcheck failed; restarting instance"
                );
                let _ = adapter
                    .stop_with_timeout(
                        service_id,
                        handle,
                        record.definition.lifecycle.shutdown_timeout_seconds,
                    )
                    .await;
                let _ = adapter.remove(service_id, handle).await;
                registry.record_failure_for_generation(service_id, generation, None, Some(reason));
                let health = health_engine.evaluate_health();
                warn!(
                    subsystem = CONTROLLER_SUBSYSTEM_LABEL,
                    state = ?subsystem_state_for_health(health),
                    "Aggregated UCI SubsystemStatus state changed due to unhealthy container"
                );
                if let Some((attempt, backoff)) =
                    registry.schedule_retry_for_generation(service_id, generation, max_retries, now)
                {
                    info!(
                        service = service_id,
                        restart_count = attempt,
                        backoff_seconds = backoff.as_secs(),
                        "Scheduled non-blocking recovery retry for unhealthy container"
                    );
                }
                return;
            }
            RuntimeObservation::Stopped { exit_code } => {
                if exit_code == Some(0)
                    && record.readiness.reached_ready
                    && registry.record_clean_exit_for_generation(service_id, generation, now)
                {
                    info!(
                        service = service_id,
                        restart_policy = ?record.definition.lifecycle.restart_policy,
                        "Service completed cleanly with exit code 0"
                    );
                    let _ = adapter.remove(service_id, handle).await;
                    if let Some((attempt, backoff)) = registry.schedule_retry_for_generation(
                        service_id,
                        generation,
                        max_retries,
                        now,
                    ) {
                        info!(
                            service = service_id,
                            restart_count = attempt,
                            backoff_seconds = backoff.as_secs(),
                            "Scheduled automatic restart for clean exit under restart_policy=always"
                        );
                    }
                    return;
                }

                let reason = if record.readiness.reached_ready {
                    "Process or container terminated unexpectedly"
                } else {
                    "Service exited before reaching Ready"
                };

                error!(
                    service = service_id,
                    exit_code = ?exit_code,
                    reason = reason,
                    "Service process or container terminated"
                );

                registry.record_observation_for_generation(
                    service_id,
                    generation,
                    RuntimeObservation::Stopped { exit_code },
                    now,
                );
                registry.record_failure_for_generation(
                    service_id,
                    generation,
                    exit_code,
                    Some(reason.to_string()),
                );

                let _ = adapter.remove(service_id, handle).await;

                let health = health_engine.evaluate_health();
                warn!(
                    subsystem = CONTROLLER_SUBSYSTEM_LABEL,
                    state = ?subsystem_state_for_health(health),
                    "Aggregated UCI SubsystemStatus state changed due to service failure"
                );

                if let Some((attempt, backoff)) =
                    registry.schedule_retry_for_generation(service_id, generation, max_retries, now)
                {
                    info!(
                        service = service_id,
                        restart_count = attempt,
                        backoff_seconds = backoff.as_secs(),
                        "Scheduled non-blocking service recovery retry"
                    );
                }
                return;
            }
        }

        // Enforce startup_timeout_seconds if the service is still not Ready after observation/probe
        if !reached_ready
            && record
                .startup_deadline
                .is_some_and(|deadline| now >= deadline)
        {
            let timeout_secs = record.definition.lifecycle.startup_timeout_seconds;
            let reason = format!("Startup timed out after {timeout_secs}s before reaching Ready");
            error!(
                service = service_id,
                handle = handle,
                %reason,
                "Service startup deadline expired; stopping instance"
            );
            let _ = adapter
                .stop_with_timeout(
                    service_id,
                    handle,
                    record.definition.lifecycle.shutdown_timeout_seconds,
                )
                .await;
            let _ = adapter.remove(service_id, handle).await;
            registry.record_failure_for_generation(service_id, generation, None, Some(reason));
            let _ =
                registry.schedule_retry_for_generation(service_id, generation, max_retries, now);
        }
    }

    async fn launch_eligible_service(
        registry: Arc<ServiceRegistry>,
        health_engine: Arc<HealthEngine>,
        adapter: Arc<dyn RuntimeAdapter>,
        record: crate::registry::ServiceRecord,
        max_retries: u32,
        now: Instant,
    ) {
        let service_id = &record.definition.id;
        let Some((generation, _op_id)) = registry.begin_launch(service_id, now) else {
            return;
        };

        let timeout_secs = record.definition.lifecycle.startup_timeout_seconds;
        let opts = record.definition.adapter_options();
        let start_res = tokio::time::timeout(
            Duration::from_secs(u64::from(timeout_secs)),
            adapter.start(service_id, &record.definition.reference, opts),
        )
        .await
        .unwrap_or_else(|_| {
            Err(crate::adapters::AdapterError::StartFailed {
                id: service_id.clone(),
                reason: format!("Startup timed out after {timeout_secs}s"),
            })
        });

        match start_res {
            Ok(new_handle) => {
                if !registry.record_start_for_generation(service_id, generation, &new_handle, now) {
                    let _ = adapter
                        .stop_with_timeout(
                            service_id,
                            &new_handle,
                            record.definition.lifecycle.shutdown_timeout_seconds,
                        )
                        .await;
                    let _ = adapter.remove(service_id, &new_handle).await;
                    return;
                }

                if record.readiness.basis == ReadinessBasis::HttpProbe {
                    Self::evaluate_http_probe(&registry, &record, generation, now).await;
                } else if record.definition.runtime == RuntimeType::Container {
                    let obs = adapter.observe(&new_handle).await;
                    registry.record_observation_for_generation(service_id, generation, obs, now);
                }

                let health = health_engine.evaluate_health();
                info!(
                    service = service_id,
                    handle = new_handle,
                    generation = generation,
                    subsystem = CONTROLLER_SUBSYSTEM_LABEL,
                    state = ?subsystem_state_for_health(health),
                    "Service started"
                );
            }
            Err(e) => {
                error!(
                    service = service_id,
                    generation = generation,
                    error = %e,
                    "Service launch attempt failed"
                );
                registry.record_failure_for_generation(
                    service_id,
                    generation,
                    None,
                    Some(format!("Start failed: {e}")),
                );
                let _ = registry.schedule_retry_for_generation(
                    service_id,
                    generation,
                    max_retries,
                    now,
                );
            }
        }
    }

    async fn evaluate_http_probe(
        registry: &ServiceRegistry,
        record: &crate::registry::ServiceRecord,
        generation: u64,
        now: Instant,
    ) -> bool {
        let service_id = &record.definition.id;
        let (Some(port), Some(path)) = (
            record.definition.health_check.port,
            record.definition.health_check.path.as_deref(),
        ) else {
            return false;
        };
        let host = record
            .definition
            .health_check
            .host
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| {
                if record.definition.runtime == RuntimeType::Http {
                    record.definition.reference.trim()
                } else {
                    "127.0.0.1"
                }
            });

        if probe_http_endpoint(host, port, path).await {
            registry.record_ready_for_generation(service_id, generation, now)
        } else {
            let _ = registry.record_probe_failure_for_generation(service_id, generation, now);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::AdapterOptions;
    use crate::adapters::binary::BinaryAdapter;
    use crate::config::{
        DesiredState, LifecycleConfig, RestartPolicy, RuntimeType, ServiceDefinition,
    };
    use crate::health::models::SystemHealthState;

    async fn wait_until_stopped(pid: &str) {
        let status_path = format!("/proc/{pid}/status");
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let alive = std::fs::read_to_string(&status_path).is_ok_and(|status| {
                !status.lines().any(|line| {
                    line.starts_with("State:") && (line.contains('Z') || line.contains('X'))
                })
            });
            if !alive {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn detects_failure_and_recovers_service() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1);

        let def = ServiceDefinition {
            id: "reconcile-test".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            command: Some(vec!["1".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::OnFailure,
                startup_timeout_seconds: 5,
                ..Default::default()
            },
            ..Default::default()
        };

        let adapter = Arc::new(BinaryAdapter::new());
        let cmd = vec!["1".to_string()];
        let opts = AdapterOptions {
            command: Some(&cmd),
            ..Default::default()
        };

        let handle = adapter
            .start("reconcile-test", "sleep", opts)
            .await
            .expect("should spawn sleep");

        registry.register(def);
        registry.record_start("reconcile-test", &handle);
        reconciler.register_adapter("reconcile-test", Arc::clone(&adapter) as _);

        assert_eq!(health_engine.evaluate_health(), SystemHealthState::Healthy);

        // Simulate unexpected crash (SIGKILL -> non-zero termination)
        let _ = tokio::process::Command::new("kill")
            .args(["-KILL", &handle])
            .status()
            .await;
        wait_until_stopped(&handle).await;

        let t0 = Instant::now();
        // Pass 1 detects crash and schedules non-blocking retry (2s backoff in Pending)
        reconciler.reconcile_at(t0).await;
        let pending = registry
            .get_service("reconcile-test")
            .expect("record exists");
        assert_eq!(pending.state, ServiceState::Pending);
        assert_eq!(pending.episode_restart_count, 1);
        assert_eq!(pending.total_restart_count, 1);

        // Pass 2 after 2s backoff launches replacement and reaches Ready
        reconciler.reconcile_at(t0 + Duration::from_secs(2)).await;
        let record = registry
            .get_service("reconcile-test")
            .expect("record exists");
        assert_eq!(record.state, ServiceState::Ready);
        assert_eq!(record.episode_restart_count, 1);
        assert_eq!(record.total_restart_count, 1);
        assert_eq!(health_engine.evaluate_health(), SystemHealthState::Healthy);

        let _ = reconciler.stop_service("reconcile-test").await;
    }

    #[tokio::test]
    async fn reconciles_services_concurrently_without_blocking() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Arc::new(Reconciler::new(
            Arc::clone(&registry),
            Arc::clone(&health_engine),
            1,
        ));

        let def1 = ServiceDefinition {
            id: "s1".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sh".to_string(),
            command: Some(vec!["-c".to_string(), "exit 1".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::OnFailure,
                startup_timeout_seconds: 5,
                ..Default::default()
            },
            ..Default::default()
        };

        let def2 = ServiceDefinition {
            id: "s2".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            command: Some(vec!["10".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::OnFailure,
                startup_timeout_seconds: 5,
                ..Default::default()
            },
            ..Default::default()
        };

        let adapter = Arc::new(BinaryAdapter::new());
        registry.register(def1);
        registry.register(def2);

        let h1 = adapter
            .start(
                "s1",
                "sh",
                AdapterOptions {
                    command: Some(&["-c".to_string(), "exit 1".to_string()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let h2 = adapter
            .start(
                "s2",
                "sleep",
                AdapterOptions {
                    command: Some(&["10".to_string()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        registry.record_start("s1", &h1);
        registry.record_start("s2", &h2);
        // Set s1 to attempt 4 so its next backoff is 16s; reconcile_once must still complete immediately
        for _ in 0..3 {
            registry.increment_restarts("s1");
        }

        reconciler.register_adapter("s1", Arc::clone(&adapter) as _);
        reconciler.register_adapter("s2", Arc::clone(&adapter) as _);

        wait_until_stopped(&h1).await;

        let start = std::time::Instant::now();
        reconciler.reconcile_once().await;
        let elapsed = start.elapsed();

        assert!(elapsed < Duration::from_secs(1));
        let r1 = registry.get_service("s1").unwrap();
        assert_eq!(r1.state, ServiceState::Pending);
        assert_eq!(r1.episode_restart_count, 4);
        let r2 = registry.get_service("s2").unwrap();
        assert_eq!(r2.state, ServiceState::Ready);

        let _ = adapter.stop("s2", &h2).await;
    }

    #[tokio::test]
    async fn reconciler_respects_max_restart_attempt_cap() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1)
            .with_max_retries(2);

        let def = ServiceDefinition {
            id: "cap-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sh".to_string(),
            command: Some(vec!["-c".to_string(), "exit 1".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::OnFailure,
                startup_timeout_seconds: 5,
                ..Default::default()
            },
            ..Default::default()
        };

        let adapter = Arc::new(BinaryAdapter::new());
        let handle = adapter
            .start(
                "cap-svc",
                "sh",
                AdapterOptions {
                    command: Some(&["-c".to_string(), "exit 1".to_string()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        registry.register(def);
        registry.record_start("cap-svc", &handle);
        reconciler.register_adapter("cap-svc", Arc::clone(&adapter) as _);

        // Artificially set restart count to max (2)
        registry.increment_restarts("cap-svc");
        registry.increment_restarts("cap-svc");

        wait_until_stopped(&handle).await;
        reconciler.reconcile_once().await;

        let record = registry.get_service("cap-svc").unwrap();
        assert_eq!(record.state, ServiceState::Failed);
        assert_eq!(registry.controller_state(), ControllerState::Faulted);
        assert!(
            record
                .failure_reason
                .unwrap_or_default()
                .contains("Exceeded maximum restart attempt cap")
        );
    }

    #[tokio::test]
    async fn reconciler_stops_service_with_timeout() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1);

        let def = ServiceDefinition {
            id: "stop-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            command: Some(vec!["10".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                shutdown_timeout_seconds: 2,
                ..Default::default()
            },
            ..Default::default()
        };

        let adapter = Arc::new(BinaryAdapter::new());
        let handle = adapter
            .start(
                "stop-svc",
                "sleep",
                AdapterOptions {
                    command: Some(&["10".to_string()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        registry.register(def);
        registry.record_start("stop-svc", &handle);
        reconciler.register_adapter("stop-svc", adapter);

        let res = reconciler.stop_service("stop-svc").await;
        assert!(res.is_ok());

        let record = registry.get_service("stop-svc").unwrap();
        assert_eq!(record.state, ServiceState::Stopped);
    }

    fn test_def(
        id: &str,
        deps: &[&str],
        desired_state: DesiredState,
        restart_policy: RestartPolicy,
    ) -> ServiceDefinition {
        ServiceDefinition {
            id: id.to_string(),
            runtime: RuntimeType::Binary,
            reference: id.to_string(),
            dependencies: deps.iter().map(|s| (*s).to_string()).collect(),
            lifecycle: LifecycleConfig {
                desired_state,
                restart_policy,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn reconciler_records_clean_exit_for_never_restart_policy_service() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1);

        let def = ServiceDefinition {
            id: "oneshot-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sh".to_string(),
            command: Some(vec!["-c".to_string(), "exit 0".to_string()]),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::Never,
                ..Default::default()
            },
            ..Default::default()
        };

        let adapter = Arc::new(BinaryAdapter::new());
        let cmd = vec!["-c".to_string(), "exit 0".to_string()];
        let handle = adapter
            .start(
                "oneshot-svc",
                "sh",
                AdapterOptions {
                    command: Some(&cmd),
                    ..Default::default()
                },
            )
            .await
            .expect("should spawn sh");

        registry.register(def);
        registry.record_start("oneshot-svc", &handle);
        reconciler.register_adapter("oneshot-svc", Arc::clone(&adapter) as _);

        wait_until_stopped(&handle).await;
        reconciler.reconcile_once().await;

        let record = registry.get_service("oneshot-svc").unwrap();
        assert_eq!(record.state, ServiceState::Stopped);
        assert!(record.completed_cleanly);
        assert_eq!(record.last_exit_code, Some(0));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn reconciler_enforces_dependency_gating_degradation_exit_policies_and_nonblocking_retries()
     {
        struct ScriptedAdapter {
            start_results: std::sync::Mutex<std::collections::VecDeque<Result<String, String>>>,
            observations: DashMap<String, RuntimeObservation>,
            stopped_order: Arc<std::sync::Mutex<Vec<(String, String)>>>,
            fail_stops: std::sync::atomic::AtomicBool,
        }

        #[async_trait::async_trait]
        impl RuntimeAdapter for ScriptedAdapter {
            async fn start(
                &self,
                id: &str,
                _reference: &str,
                _options: AdapterOptions<'_>,
            ) -> Result<String, crate::adapters::AdapterError> {
                let res = self
                    .start_results
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| Ok(format!("{id}-default")));
                match res {
                    Ok(handle) => {
                        self.observations.insert(
                            handle.clone(),
                            RuntimeObservation::Running {
                                handle: handle.clone(),
                            },
                        );
                        Ok(handle)
                    }
                    Err(reason) => Err(crate::adapters::AdapterError::StartFailed {
                        id: id.to_string(),
                        reason,
                    }),
                }
            }

            async fn stop(
                &self,
                id: &str,
                handle: &str,
            ) -> Result<(), crate::adapters::AdapterError> {
                if self.fail_stops.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(crate::adapters::AdapterError::StopFailed {
                        id: id.to_string(),
                        reason: "cannot terminate".to_string(),
                    });
                }
                self.stopped_order
                    .lock()
                    .unwrap()
                    .push((id.to_string(), handle.to_string()));
                self.observations.insert(
                    handle.to_string(),
                    RuntimeObservation::Stopped { exit_code: Some(0) },
                );
                Ok(())
            }

            async fn observe(&self, handle: &str) -> RuntimeObservation {
                self.observations
                    .get(handle)
                    .map_or(RuntimeObservation::Stopped { exit_code: Some(1) }, |r| {
                        r.value().clone()
                    })
            }
        }

        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1);
        let stopped_order = Arc::new(std::sync::Mutex::new(Vec::new()));

        let adapter = Arc::new(ScriptedAdapter {
            start_results: std::sync::Mutex::new(std::collections::VecDeque::from([
                Err("initial start failure".to_string()),
                Ok("dep-h1".to_string()),
                Ok("app-h1".to_string()),
                Ok("dep-h2".to_string()),
            ])),
            observations: DashMap::new(),
            stopped_order: Arc::clone(&stopped_order),
            fail_stops: std::sync::atomic::AtomicBool::new(false),
        });

        registry.register(test_def(
            "disabled-svc",
            &[],
            DesiredState::Stopped,
            RestartPolicy::OnFailure,
        ));
        registry.register(test_def(
            "dep-svc",
            &[],
            DesiredState::Running,
            RestartPolicy::OnFailure,
        ));
        registry.register(test_def(
            "app-svc",
            &["dep-svc"],
            DesiredState::Running,
            RestartPolicy::OnFailure,
        ));
        for id in ["disabled-svc", "dep-svc", "app-svc"] {
            reconciler.register_adapter(id, Arc::clone(&adapter) as _);
        }

        // Pass 1 (t0): dep-svc fails initial launch and enters Pending with 2s backoff; app-svc stays Pending
        let t0 = Instant::now();
        reconciler.reconcile_at(t0).await;
        assert_eq!(
            registry.get_service("disabled-svc").unwrap().state,
            ServiceState::Stopped
        );
        let dep_after_fail = registry.get_service("dep-svc").unwrap();
        assert_eq!(dep_after_fail.state, ServiceState::Pending);
        assert_eq!(dep_after_fail.episode_restart_count, 1);
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Pending
        );

        // Before 2s backoff expires (t0 + 1s), neither dep-svc nor app-svc launches
        reconciler.reconcile_at(t0 + Duration::from_secs(1)).await;
        assert_eq!(
            registry.get_service("dep-svc").unwrap().state,
            ServiceState::Pending
        );

        // At t0 + 2s, dep-svc retry launches and reaches Ready; next pass launches app-svc
        let t1 = t0 + Duration::from_secs(2);
        reconciler.reconcile_at(t1).await;
        assert_eq!(
            registry.get_service("dep-svc").unwrap().state,
            ServiceState::Ready
        );
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Pending
        );

        reconciler.reconcile_at(t1).await;
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Ready
        );
        assert_eq!(registry.controller_state(), ControllerState::Running);

        // Unknown observation transitions dep-svc to Unknown (and degrades app-svc) without false restart
        adapter
            .observations
            .insert("dep-h1".to_string(), RuntimeObservation::Unknown);
        reconciler.reconcile_at(t1 + Duration::from_secs(1)).await;
        assert_eq!(
            registry.get_service("dep-svc").unwrap().state,
            ServiceState::Unknown
        );
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Degraded
        );
        adapter.observations.insert(
            "dep-h1".to_string(),
            RuntimeObservation::Running {
                handle: "dep-h1".to_string(),
            },
        );
        reconciler.reconcile_at(t1 + Duration::from_secs(2)).await;
        assert_eq!(
            registry.get_service("dep-svc").unwrap().state,
            ServiceState::Ready
        );
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Ready
        );

        // Dependency crash degrades executing dependent without restarting dependent
        adapter.observations.insert(
            "dep-h1".to_string(),
            RuntimeObservation::Stopped { exit_code: Some(1) },
        );
        let t2 = t1 + Duration::from_secs(5);
        reconciler.reconcile_at(t2).await;
        let dep_crashed = registry.get_service("dep-svc").unwrap();
        assert_eq!(dep_crashed.state, ServiceState::Pending);
        assert_eq!(dep_crashed.episode_restart_count, 2);
        let app_degraded = registry.get_service("app-svc").unwrap();
        assert_eq!(app_degraded.state, ServiceState::Degraded);
        assert_eq!(app_degraded.current_handle.as_deref(), Some("app-h1"));
        assert_eq!(app_degraded.total_restart_count, 0);
        assert_eq!(registry.controller_state(), ControllerState::Degraded);

        // After 4s second-attempt backoff (t2 + 4s), dep-svc recovers (dep-h2) and app-svc restores to Ready
        let t3 = t2 + Duration::from_secs(4);
        reconciler.reconcile_at(t3).await;
        assert_eq!(
            registry.get_service("dep-svc").unwrap().state,
            ServiceState::Ready
        );
        assert_eq!(
            registry.get_service("app-svc").unwrap().state,
            ServiceState::Ready
        );

        // After 60 consecutive seconds in Ready (t3 + 60s), episode_restart_count resets to 0 while total stays 2
        let t4 = t3 + Duration::from_secs(60);
        reconciler.reconcile_at(t4).await;
        let dep_reset = registry.get_service("dep-svc").unwrap();
        assert_eq!(dep_reset.episode_restart_count, 0);
        assert_eq!(dep_reset.total_restart_count, 2);

        // Clean exit 0 under OnFailure transitions app-svc to Stopped without restarting
        adapter.observations.insert(
            "app-h1".to_string(),
            RuntimeObservation::Stopped { exit_code: Some(0) },
        );
        let t5 = t4 + Duration::from_secs(2);
        reconciler.reconcile_at(t5).await;
        let app_clean = registry.get_service("app-svc").unwrap();
        assert_eq!(app_clean.state, ServiceState::Stopped);
        assert!(app_clean.completed_cleanly);
        assert_eq!(app_clean.total_restart_count, 0);

        // Clean exit 0 under Always schedules a restart in Pending and recovers after 2s
        registry.register(test_def(
            "always-svc",
            &["dep-svc"],
            DesiredState::Running,
            RestartPolicy::Always,
        ));
        reconciler.register_adapter("always-svc", Arc::clone(&adapter) as _);
        let t6 = t5 + Duration::from_secs(1);
        reconciler.reconcile_at(t6).await;
        reconciler.reconcile_at(t6).await;
        let always_h1 = registry
            .active_handle("always-svc")
            .expect("always-svc handle");
        adapter.observations.insert(
            always_h1,
            RuntimeObservation::Stopped { exit_code: Some(0) },
        );
        let t7 = t6 + Duration::from_secs(1);
        reconciler.reconcile_at(t7).await;
        assert_eq!(
            registry.get_service("always-svc").unwrap().state,
            ServiceState::Pending
        );
        reconciler.reconcile_at(t7 + Duration::from_secs(2)).await;
        assert_eq!(
            registry.get_service("always-svc").unwrap().state,
            ServiceState::Ready
        );

        // Controlled shutdown stops dependents (always-svc) before dependencies (dep-svc) and only stops current_handle
        let ordered = vec![
            "disabled-svc".to_string(),
            "dep-svc".to_string(),
            "app-svc".to_string(),
            "always-svc".to_string(),
        ];
        assert!(reconciler.shutdown(&ordered).await);
        assert_eq!(registry.controller_state(), ControllerState::Stopped);
        let stops = stopped_order.lock().unwrap().clone();
        assert_eq!(stops.len(), 2);
        assert_eq!(stops[0].0, "always-svc");
        assert_eq!(stops[1], ("dep-svc".to_string(), "dep-h2".to_string()));

        // Verify structured lifecycle transition events across startup, crash recovery, and shutdown
        let events = registry.lifecycle_events();
        assert!(!events.is_empty());
        for window in events.windows(2) {
            assert!(window[1].sequence > window[0].sequence);
            assert_eq!(window[1].run_id, registry.run_id());
        }
        assert!(events.iter().any(|e| {
            e.service_id.as_deref() == Some("dep-svc")
                && e.previous_state == "ready"
                && e.new_state == "failed"
                && e.exit_code == Some(1)
                && e.outcome == "failed"
        }));
        assert!(events.iter().any(|e| {
            e.service_id.as_deref() == Some("dep-svc")
                && e.previous_state == "failed"
                && e.new_state == "pending"
                && e.cause.contains("scheduled recovery attempt")
        }));
        assert!(events.iter().any(|e| {
            e.service_id.as_deref() == Some("dep-svc")
                && e.previous_state == "starting"
                && e.new_state == "ready"
                && e.handle.as_deref() == Some("dep-h2")
                && e.outcome == "recovered"
        }));
        assert!(events.iter().any(|e| {
            e.scope == crate::registry::LifecycleEventScope::Controller
                && e.new_state == "draining"
                && e.outcome == "transitioned"
        }));
        assert!(events.iter().any(|e| {
            e.scope == crate::registry::LifecycleEventScope::Controller
                && e.previous_state == "draining"
                && e.new_state == "stopped"
                && e.outcome == "stopped"
        }));

        // Incomplete cleanup during shutdown retains handle, sets Faulted, and returns false
        adapter
            .fail_stops
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let fault_registry = Arc::new(ServiceRegistry::new());
        let fault_health = Arc::new(HealthEngine::new(Arc::clone(&fault_registry)));
        let fault_reconciler = Reconciler::new(Arc::clone(&fault_registry), fault_health, 1);
        fault_registry.register(test_def(
            "stuck-svc",
            &[],
            DesiredState::Running,
            RestartPolicy::OnFailure,
        ));
        fault_registry.record_start("stuck-svc", "stuck-h1");
        fault_reconciler.register_adapter("stuck-svc", adapter);
        assert!(!fault_reconciler.shutdown(&["stuck-svc".to_string()]).await);
        assert_eq!(fault_registry.controller_state(), ControllerState::Faulted);
        let stuck_rec = fault_registry.get_service("stuck-svc").unwrap();
        assert_eq!(stuck_rec.state, ServiceState::Failed);
        assert_eq!(stuck_rec.current_handle.as_deref(), Some("stuck-h1"));
    }

    #[tokio::test]
    async fn shutdown_stops_sibling_leaf_services_concurrently_before_shared_dependency() {
        use crate::adapters::{AdapterError, AdapterOptions};
        use async_trait::async_trait;

        struct BarrierWaveAdapter {
            leaf_barrier: tokio::sync::Barrier,
            events: std::sync::Mutex<Vec<String>>,
        }

        #[async_trait]
        impl RuntimeAdapter for BarrierWaveAdapter {
            async fn start(
                &self,
                id: &str,
                _reference: &str,
                _options: AdapterOptions<'_>,
            ) -> Result<String, AdapterError> {
                Ok(format!("{id}-h1"))
            }
            async fn stop(&self, _id: &str, _handle: &str) -> Result<(), AdapterError> {
                Ok(())
            }
            async fn stop_with_timeout(
                &self,
                id: &str,
                _handle: &str,
                _shutdown_timeout_seconds: u32,
            ) -> Result<(), AdapterError> {
                if id != "sleet" {
                    // Would deadlock/time out if leaf services stopped sequentially!
                    self.leaf_barrier.wait().await;
                }
                self.events.lock().unwrap().push(id.to_string());
                Ok(())
            }
            async fn remove(&self, _id: &str, _handle: &str) -> Result<(), AdapterError> {
                Ok(())
            }
            async fn observe(&self, handle: &str) -> RuntimeObservation {
                RuntimeObservation::Running {
                    handle: handle.to_string(),
                }
            }
        }

        let registry = Arc::new(ServiceRegistry::new());
        let health = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), health, 1);
        let adapter: Arc<BarrierWaveAdapter> = Arc::new(BarrierWaveAdapter {
            leaf_barrier: tokio::sync::Barrier::new(2),
            events: std::sync::Mutex::new(Vec::new()),
        });

        for (id, deps) in [
            ("sleet", &[][..]),
            ("rf-skill", &["sleet"][..]),
            ("ir-skill", &["sleet"][..]),
        ] {
            registry.register(test_def(
                id,
                deps,
                DesiredState::Running,
                RestartPolicy::OnFailure,
            ));
            registry.record_start(id, &format!("{id}-h1"));
            reconciler.register_adapter(id, Arc::clone(&adapter) as _);
        }

        let ordered = vec![
            "sleet".to_string(),
            "rf-skill".to_string(),
            "ir-skill".to_string(),
        ];
        assert!(
            tokio::time::timeout(Duration::from_secs(2), reconciler.shutdown(&ordered))
                .await
                .expect("concurrent leaf wave should pass 2-party barrier without stalling")
        );
        let events = adapter.events.lock().unwrap().clone();
        assert_eq!(events.len(), 3);
        assert_eq!(events[2], "sleet");
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn reconciler_probes_http_readiness_degrades_after_three_failures_and_recovers() {
        use crate::adapters::http::HttpMonitorAdapter;
        use crate::config::HealthCheckConfig;
        use std::sync::atomic::{AtomicU16, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test HTTP probe listener");
        let port = listener.local_addr().unwrap().port();
        let status_code = Arc::new(AtomicU16::new(503));
        let server_code = Arc::clone(&status_code);

        let server_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let code = server_code.load(Ordering::SeqCst);
                let mut req_buf = [0u8; 256];
                let _ = stream.read(&mut req_buf).await;
                let reason = if code == 200 {
                    "OK"
                } else {
                    "Service Unavailable"
                };
                // Send status line across fragmented writes followed by non-UTF-8 body bytes
                let _ = stream.write_all(b"HTTP/1.1 ").await;
                let _ = stream.flush().await;
                let mut rest =
                    format!("{code} {reason}\r\nContent-Length: 4\r\nConnection: close\r\n\r\n")
                        .into_bytes();
                rest.extend_from_slice(&[0xff, 0xfe, b'o', b'k']);
                let _ = stream.write_all(&rest).await;
            }
        });

        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), Arc::clone(&health_engine), 1);
        let http_adapter = Arc::new(HttpMonitorAdapter::new());

        registry.register(ServiceDefinition {
            id: "http-mon".to_string(),
            runtime: RuntimeType::Http,
            reference: "127.0.0.1".to_string(),
            lifecycle: LifecycleConfig {
                startup_timeout_seconds: 5,
                ..Default::default()
            },
            health_check: HealthCheckConfig {
                host: None,
                port: Some(port),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        });
        reconciler.register_adapter("http-mon", Arc::clone(&http_adapter) as _);

        // Initial launch while endpoint returns 503 stays in Running (not Ready)
        let t0 = Instant::now();
        reconciler.reconcile_at(t0).await;
        let rec_running = registry.get_service("http-mon").unwrap();
        assert_eq!(rec_running.state, ServiceState::Running);
        assert!(!rec_running.readiness.ready);
        assert_eq!(rec_running.readiness.consecutive_failures, 1);

        // Endpoint returns 200 OK right at startup_deadline (t0 + 5s) -> probe runs before deadline check and transitions to Ready
        status_code.store(200, Ordering::SeqCst);
        let t1 = t0 + Duration::from_secs(5);
        reconciler.reconcile_at(t1).await;
        let rec_ready = registry.get_service("http-mon").unwrap();
        assert_eq!(rec_ready.state, ServiceState::Ready);
        assert!(rec_ready.readiness.ready);
        assert_eq!(rec_ready.readiness.consecutive_failures, 0);

        // 3 consecutive 503 probe failures transition Ready -> Degraded
        status_code.store(503, Ordering::SeqCst);
        for step in 1..=2 {
            reconciler
                .reconcile_at(t1 + Duration::from_secs(step))
                .await;
            assert_eq!(
                registry.get_service("http-mon").unwrap().state,
                ServiceState::Ready
            );
        }
        reconciler.reconcile_at(t1 + Duration::from_secs(3)).await;
        let rec_degraded = registry.get_service("http-mon").unwrap();
        assert_eq!(rec_degraded.state, ServiceState::Degraded);
        assert!(!rec_degraded.readiness.ready);
        assert_eq!(rec_degraded.readiness.consecutive_failures, 3);

        // Passing 200 OK probe restores Degraded -> Ready
        status_code.store(200, Ordering::SeqCst);
        reconciler.reconcile_at(t1 + Duration::from_secs(4)).await;
        assert_eq!(
            registry.get_service("http-mon").unwrap().state,
            ServiceState::Ready
        );

        // Service that never passes HTTP readiness before startup_timeout_seconds fails and schedules retry
        status_code.store(503, Ordering::SeqCst);
        registry.register(ServiceDefinition {
            id: "http-timeout".to_string(),
            runtime: RuntimeType::Http,
            reference: "localhost".to_string(),
            lifecycle: LifecycleConfig {
                startup_timeout_seconds: 3,
                ..Default::default()
            },
            health_check: HealthCheckConfig {
                host: None,
                port: Some(port),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        });
        reconciler.register_adapter("http-timeout", http_adapter);
        let t2 = t1 + Duration::from_secs(5);
        reconciler.reconcile_at(t2).await;
        assert_eq!(
            registry.get_service("http-timeout").unwrap().state,
            ServiceState::Running
        );
        reconciler.reconcile_at(t2 + Duration::from_secs(3)).await;
        let timed_out = registry.get_service("http-timeout").unwrap();
        assert_eq!(timed_out.state, ServiceState::Pending);
        assert_eq!(timed_out.episode_restart_count, 1);

        server_task.abort();
    }

    #[tokio::test]
    async fn shutdown_removes_starting_handle_only_for_container_runtime() {
        use crate::adapters::AdapterError;

        struct RemoveRecordingAdapter {
            removed: std::sync::Mutex<Vec<(String, String)>>,
        }
        #[async_trait::async_trait]
        impl RuntimeAdapter for RemoveRecordingAdapter {
            async fn start(
                &self,
                _: &str,
                _: &str,
                _: AdapterOptions<'_>,
            ) -> Result<String, AdapterError> {
                Ok("unused".to_string())
            }
            async fn stop(&self, _: &str, _: &str) -> Result<(), AdapterError> {
                Ok(())
            }
            async fn remove(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
                self.removed
                    .lock()
                    .unwrap()
                    .push((id.to_string(), handle.to_string()));
                Ok(())
            }
            async fn observe(&self, _: &str) -> RuntimeObservation {
                RuntimeObservation::Unknown
            }
        }

        let registry = Arc::new(ServiceRegistry::new());
        let health = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Reconciler::new(Arc::clone(&registry), health, 1);
        let adapter = Arc::new(RemoveRecordingAdapter {
            removed: std::sync::Mutex::new(Vec::new()),
        });

        for (id, runtime) in [
            ("ctr-starting", RuntimeType::Container),
            ("sys-starting", RuntimeType::Systemd),
        ] {
            registry.register(ServiceDefinition {
                id: id.to_string(),
                runtime,
                reference: "example".to_string(),
                ..Default::default()
            });
            let _ = registry.begin_launch(id, Instant::now());
            reconciler.register_adapter(id, Arc::clone(&adapter) as Arc<dyn RuntimeAdapter>);
        }

        assert!(
            reconciler
                .shutdown(&["ctr-starting".to_string(), "sys-starting".to_string()])
                .await
        );
        let removed = adapter.removed.lock().unwrap().clone();
        assert_eq!(
            removed,
            vec![("ctr-starting".to_string(), "ctr-starting".to_string())]
        );
    }
}
