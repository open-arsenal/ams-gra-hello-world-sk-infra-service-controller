//! Service Lifecycle Controller binary entry point.

use service_controller::adapters::RuntimeAdapter;
use service_controller::config::{
    CliAction, ControllerEnvConfig, DesiredState, RuntimeType, ServiceDefinition, parse_cli_args,
    resolve_default_target_path,
};
use service_controller::health::{
    CONTROLLER_SUBSYSTEM_LABEL, HealthEngine, subsystem_state_for_health,
};
use service_controller::lifecycle::Reconciler;
use service_controller::oms::{OmsBridge, OmsBridgeConfig, OmsBridgeHandle};
use service_controller::registry::{ControllerState, ServiceRegistry, ServiceState};
use std::env;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;
#[cfg(not(unix))]
use tokio::signal;
use tracing::{error, info};

const HELP: &str = "\
Service Lifecycle Controller for AMS GRA

Usage: service-controller [FLAGS] [PATH]

Flags:
  -h, --help          Print help
  -v, --version       Print version
      --health-check  Probe local /health endpoint and exit

Path precedence:
  CLI [PATH] > SERVICE_CONTROLLER_SERVICES_DIR (required)";

async fn start_services(
    definitions: Vec<ServiceDefinition>,
    registry: &Arc<ServiceRegistry>,
    reconciler: &Arc<Reconciler>,
    container_runtime: Option<&str>,
) -> Vec<String> {
    if registry.is_shutting_down() {
        return Vec::new();
    }

    let mut ordered_ids = Vec::with_capacity(definitions.len());
    let binary_adapter: Arc<dyn RuntimeAdapter> =
        Arc::new(service_controller::adapters::binary::BinaryAdapter::new());
    let container_adapter: Arc<dyn RuntimeAdapter> =
        Arc::new(service_controller::adapters::container::ContainerAdapter::new(container_runtime));
    let systemd_adapter: Arc<dyn RuntimeAdapter> =
        Arc::new(service_controller::adapters::systemd::SystemdAdapter::new());
    let http_adapter: Arc<dyn RuntimeAdapter> =
        Arc::new(service_controller::adapters::http::HttpMonitorAdapter::new());

    registry.set_controller_state(ControllerState::Reconciling);

    for def in definitions {
        let service_id = def.id.clone();

        if !service_controller::adapters::container::is_valid_service_id(&service_id) {
            error!(
                service = service_id,
                "Skipping service launch due to invalid service identifier"
            );
            registry.register(def);
            registry.record_failure(
                &service_id,
                None,
                Some("Invalid service identifier".to_string()),
            );
            ordered_ids.push(service_id);
            continue;
        }

        let adapter = match def.runtime {
            RuntimeType::Binary => Arc::clone(&binary_adapter),
            RuntimeType::Container => Arc::clone(&container_adapter),
            RuntimeType::Systemd => Arc::clone(&systemd_adapter),
            RuntimeType::Http => Arc::clone(&http_adapter),
        };
        reconciler.register_adapter(&service_id, adapter);

        let desired_state = def.lifecycle.desired_state;
        registry.register(def);
        if desired_state == DesiredState::Running {
            registry.update_state(&service_id, ServiceState::Pending);
        } else {
            info!(
                service = service_id,
                "Service configured with desired_state=stopped; skipping launch"
            );
        }
        info!(service = service_id, "Registered service definition");
        ordered_ids.push(service_id);
    }

    // Drive initial dependency-gated startup waves through Reconciler
    let max_waves = ordered_ids.len().max(1);
    for _ in 0..max_waves {
        if registry.is_shutting_down() {
            break;
        }
        reconciler.reconcile_once().await;
        if registry.is_shutting_down() {
            break;
        }
        let now = Instant::now();
        let has_ready_wave = ordered_ids.iter().any(|id| {
            registry
                .get_service(id)
                .is_some_and(|r| r.next_retry_at.is_none() && registry.can_launch(id, now))
        });
        if !has_ready_wave {
            break;
        }
    }

    if !registry.is_shutting_down() {
        registry.update_controller_state();
    }
    ordered_ids
}

async fn shutdown_services(ordered_service_ids: Vec<String>, reconciler: &Arc<Reconciler>) -> bool {
    reconciler.shutdown(&ordered_service_ids).await
}

async fn stop_reconciler_and_services(
    mut reconciler_task: tokio::task::JoinHandle<()>,
    ordered_service_ids: Vec<String>,
    reconciler: &Arc<Reconciler>,
) -> bool {
    reconciler.request_shutdown();
    if tokio::time::timeout(std::time::Duration::from_secs(5), &mut reconciler_task)
        .await
        .is_err()
    {
        reconciler_task.abort();
    }
    shutdown_services(ordered_service_ids, reconciler).await
}

fn spawn_shutdown_signal_guard(
    reconciler: Arc<Reconciler>,
) -> Result<
    (
        tokio::sync::oneshot::Receiver<&'static str>,
        tokio::task::JoinHandle<()>,
    ),
    std::io::Error,
> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint = signal(SignalKind::interrupt())?;
        let mut sigterm = signal(SignalKind::terminate())?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let first = tokio::select! {
                _ = sigint.recv() => "SIGINT",
                _ = sigterm.recv() => "SIGTERM",
            };
            reconciler.request_shutdown();
            let _ = tx.send(first);
            loop {
                let sig = tokio::select! {
                    opt = sigint.recv() => match opt { Some(()) => "SIGINT", None => break },
                    opt = sigterm.recv() => match opt { Some(()) => "SIGTERM", None => break },
                };
                info!(
                    signal = sig,
                    "Shutdown already in progress; continuing graceful service drain"
                );
            }
        });
        Ok((rx, handle))
    }
    #[cfg(not(unix))]
    {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            if signal::ctrl_c().await.is_ok() {
                reconciler.request_shutdown();
                let _ = tx.send("SIGINT");
            }
        });
        Ok((rx, handle))
    }
}

async fn supervise_until_shutdown(
    started_services: Vec<String>,
    registry: &Arc<ServiceRegistry>,
    health_engine: &Arc<HealthEngine>,
    reconciler: &Arc<Reconciler>,
    oms_handle: Option<OmsBridgeHandle>,
    shutdown_rx: tokio::sync::oneshot::Receiver<&'static str>,
    signal_guard_task: tokio::task::JoinHandle<()>,
) -> ExitCode {
    if registry.is_shutting_down() {
        info!("Shutdown requested during initial startup; draining started services...");
        let ok = shutdown_services(started_services, reconciler).await;
        if let Some(handle) = oms_handle {
            handle.shutdown().await;
        }
        signal_guard_task.abort();
        return if ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    let initial_health = health_engine.evaluate_health();
    info!(
        subsystem = CONTROLLER_SUBSYSTEM_LABEL,
        state = ?subsystem_state_for_health(initial_health),
        "Evaluated initial aggregated UCI SubsystemStatus state"
    );

    let reconciler_handle = reconciler.clone();
    let reconciler_task = tokio::spawn(async move {
        reconciler_handle.run().await;
    });

    info!("Waiting for SIGINT or SIGTERM to stop managed services and exit...");
    if let Ok(sig) = shutdown_rx.await {
        info!(
            signal = sig,
            "Received shutdown signal; draining managed services"
        );
    } else {
        error!("Shutdown signal channel closed unexpectedly");
        stop_reconciler_and_services(reconciler_task, started_services, reconciler).await;
        if let Some(handle) = oms_handle {
            handle.shutdown().await;
        }
        signal_guard_task.abort();
        return ExitCode::FAILURE;
    }

    info!("Stopping background reconciliation loop...");
    let ok = stop_reconciler_and_services(reconciler_task, started_services, reconciler).await;
    if let Some(handle) = oms_handle {
        handle.shutdown().await;
    }
    signal_guard_task.abort();
    if !ok {
        error!("Service Controller shutdown completed with stop or cleanup failures");
        return ExitCode::FAILURE;
    }

    info!("Service Controller shutdown complete");
    ExitCode::SUCCESS
}

fn admit_service_definitions(
    target_path: &std::path::Path,
    health_port: u16,
    registry: &ServiceRegistry,
) -> Result<Vec<ServiceDefinition>, ExitCode> {
    registry.set_controller_state(ControllerState::LoadingConfig);
    info!(path = %target_path.display(), "Loading service configuration(s)");
    let definitions = match ServiceDefinition::load_directory(target_path) {
        Ok(defs) => defs,
        Err(e) => {
            registry.set_controller_state(ControllerState::Faulted);
            e.log_error();
            return Err(ExitCode::FAILURE);
        }
    };

    registry.set_controller_state(ControllerState::DiscoveringServices);
    if definitions.is_empty() {
        registry.set_controller_state(ControllerState::Faulted);
        error!(
            path = %target_path.display(),
            "Admission failed: no service definitions found in configuration path"
        );
        return Err(ExitCode::FAILURE);
    }

    if let Err(e) = ServiceDefinition::validate_against_controller_port(&definitions, health_port) {
        registry.set_controller_state(ControllerState::Faulted);
        e.log_error();
        return Err(ExitCode::FAILURE);
    }

    registry.set_controller_state(ControllerState::PlanningDeployment);
    match ServiceDefinition::resolve_dependency_order(&definitions) {
        Ok(ordered) => Ok(ordered),
        Err(e) => {
            registry.set_controller_state(ControllerState::Faulted);
            e.log_error();
            Err(ExitCode::FAILURE)
        }
    }
}

fn init_controller_tracing() {
    let raw_log_format = env::var("SERVICE_CONTROLLER_LOG_FORMAT")
        .or_else(|_| env::var("LOG_FORMAT"))
        .unwrap_or_else(|_| "text".to_string());
    let log_level = env::var("SERVICE_CONTROLLER_LOG_LEVEL").ok();
    let otlp_endpoint = env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok();
    service_controller::telemetry::init_tracing(
        &raw_log_format,
        log_level.as_deref(),
        otlp_endpoint.as_deref(),
    );
}

fn configured_self_check(
    config: Result<ControllerEnvConfig, String>,
    probe: impl FnOnce(u16) -> Result<(), String>,
) -> ExitCode {
    let port = match config {
        Ok(cfg) => cfg.health_port,
        Err(reason) => {
            error!(reason = %reason, "Invalid controller environment configuration");
            return ExitCode::FAILURE;
        }
    };
    match probe(port) {
        Ok(()) => ExitCode::SUCCESS,
        Err(reason) => {
            error!(port = port, reason = %reason, "Self health check failed");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();

    let cli_path = match parse_cli_args(&args) {
        Ok(CliAction::Help) => {
            #[allow(clippy::print_stdout)]
            {
                println!("{HELP}");
            }
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Version) => {
            #[allow(clippy::print_stdout)]
            {
                println!("service-controller {}", env!("CARGO_PKG_VERSION"));
            }
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::HealthCheck) => {
            init_controller_tracing();
            return configured_self_check(
                ControllerEnvConfig::from_env(),
                service_controller::health::run_self_health_check,
            );
        }
        Ok(CliAction::Run { cli_path }) => {
            init_controller_tracing();
            cli_path
        }
        Err(reason) => {
            #[allow(clippy::print_stderr)]
            {
                eprintln!("error: {reason}\n\n{HELP}");
            }
            return ExitCode::FAILURE;
        }
    };

    let env_config = match ControllerEnvConfig::from_env() {
        Ok(cfg) => cfg,
        Err(reason) => {
            error!(reason = %reason, "Invalid controller environment configuration");
            return ExitCode::FAILURE;
        }
    };

    let oms_config = match OmsBridgeConfig::from_env() {
        Ok(cfg) => cfg,
        Err(reason) => {
            error!(reason = %reason, "Invalid Sleet/OWP bridge environment configuration");
            return ExitCode::FAILURE;
        }
    };

    info!("Starting Service Controller");

    let Some(target_path) = cli_path.or_else(resolve_default_target_path) else {
        error!(
            "No service configuration path provided; pass [PATH] or set SERVICE_CONTROLLER_SERVICES_DIR"
        );
        return ExitCode::FAILURE;
    };

    let registry = Arc::new(ServiceRegistry::new());
    let Ok(ordered_definitions) =
        admit_service_definitions(&target_path, env_config.health_port, &registry)
    else {
        return ExitCode::FAILURE;
    };

    let _health_server_handle = service_controller::health::start_health_server(
        Arc::clone(&registry),
        env_config.health_address,
        env_config.health_port,
    );
    let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
    let reconciler = Arc::new(Reconciler::new(
        Arc::clone(&registry),
        Arc::clone(&health_engine),
        2,
    ));

    let (shutdown_rx, signal_guard_task) =
        match spawn_shutdown_signal_guard(Arc::clone(&reconciler)) {
            Ok(pair) => pair,
            Err(e) => {
                error!(error = %e, "Failed to install shutdown signal handlers");
                return ExitCode::FAILURE;
            }
        };

    let started_services = start_services(
        ordered_definitions,
        &registry,
        &reconciler,
        env_config.container_runtime.as_deref(),
    )
    .await;
    let oms_handle = oms_config
        .map(|cfg| OmsBridge::spawn(cfg, Arc::clone(&registry), Arc::clone(&health_engine)));
    supervise_until_shutdown(
        started_services,
        &registry,
        &health_engine,
        &reconciler,
        oms_handle,
        shutdown_rx,
        signal_guard_task,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use service_controller::health::start_health_server;
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    async fn http_get_json(port: u16, path: &str) -> (u16, serde_json::Value) {
        let mut stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect to health server");
        let req =
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.expect("write req");
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.expect("read resp");
        let (headers, body) = resp.split_once("\r\n\r\n").expect("http split");
        let status_code = headers
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .expect("status code");
        let json: serde_json::Value = serde_json::from_str(body).expect("json body");
        (status_code, json)
    }

    #[test]
    fn invalid_settings_never_open_a_probe_connection() {
        let result = configured_self_check(Err("invalid health port".into()), |_| {
            panic!("must not probe a fallback port on a configuration error")
        });
        assert_eq!(result, ExitCode::FAILURE);
    }

    #[test]
    fn valid_settings_probe_only_the_selected_port() {
        let cfg = ControllerEnvConfig {
            health_address: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            health_port: 31000,
            log_format: "text".into(),
            systemd_mode: "system".into(),
            container_runtime: None,
        };
        let result = configured_self_check(Ok(cfg), |port| {
            assert_eq!(port, 31000);
            Ok(())
        });
        assert_eq!(result, ExitCode::SUCCESS);
    }

    #[test]
    fn admit_service_definitions_fails_fast_and_sets_faulted_state() {
        let temp = tempfile::tempdir().expect("tempdir");

        // 1. Empty directory fails admission and sets ControllerState::Faulted
        let registry = ServiceRegistry::new();
        assert_eq!(
            admit_service_definitions(temp.path(), 21324, &registry),
            Err(ExitCode::FAILURE)
        );
        assert_eq!(registry.controller_state(), ControllerState::Faulted);

        // 2. Service colliding with controller health port fails admission
        let collide_file = temp.path().join("01-collide.service.yaml");
        std::fs::write(
            &collide_file,
            "id: collide-svc\nruntime: binary\nreference: sleep\nhealth_check:\n  port: 21324\n  path: /health\n",
        )
        .unwrap();
        let registry2 = ServiceRegistry::new();
        assert_eq!(
            admit_service_definitions(temp.path(), 21324, &registry2),
            Err(ExitCode::FAILURE)
        );
        assert_eq!(registry2.controller_state(), ControllerState::Faulted);
    }

    #[tokio::test]
    async fn end_to_end_controller_lifecycle_probes_recovery_and_shutdown() {
        let temp = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            temp.path().join("01-active.service.yaml"),
            "id: active-svc\nruntime: binary\nreference: sleep\ncommand:\n  - \"30\"\nlifecycle:\n  desired_state: running\n  restart_policy: on-failure\n  shutdown_timeout_seconds: 1\n",
        )
        .unwrap();
        std::fs::write(
            temp.path().join("02-stopped.service.yaml"),
            "id: stopped-svc\nruntime: binary\nreference: sleep\ncommand:\n  - \"30\"\ndependencies:\n  - active-svc\nlifecycle:\n  desired_state: stopped\n",
        )
        .unwrap();

        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
            listener.local_addr().unwrap().port()
        };

        let registry = Arc::new(ServiceRegistry::new());
        let ordered = admit_service_definitions(temp.path(), port, &registry)
            .expect("valid definitions should pass admission");
        assert_eq!(
            registry.controller_state(),
            ControllerState::PlanningDeployment
        );
        assert_eq!(ordered.len(), 2);

        let server_handle =
            start_health_server(Arc::clone(&registry), Ipv4Addr::LOCALHOST.into(), port);
        for _ in 0..20 {
            if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        // Before start_services, controller is in PlanningDeployment so /ready returns 503
        let (pre_r_code, pre_r_json) = http_get_json(port, "/ready").await;
        assert_eq!(pre_r_code, 503);
        assert_eq!(pre_r_json["status"], "not_ready");
        assert_eq!(pre_r_json["state"], "planning-deployment");

        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Arc::new(Reconciler::new(
            Arc::clone(&registry),
            Arc::clone(&health_engine),
            1,
        ));

        let started = start_services(ordered, &registry, &reconciler, None).await;
        assert_eq!(registry.controller_state(), ControllerState::Running);
        assert!(registry.active_handle("stopped-svc").is_none());
        let initial_pid = registry
            .active_handle("active-svc")
            .expect("active-svc should have a running PID");

        let (h_code, h_json) = http_get_json(port, "/health").await;
        assert_eq!(h_code, 200);
        assert_eq!(h_json["status"], "ok");

        let (r_code, r_json) = http_get_json(port, "/ready").await;
        assert_eq!(r_code, 200);
        assert_eq!(r_json["status"], "ready");
        assert_eq!(r_json["state"], "running");

        let (s_code, s_json) = http_get_json(port, "/status").await;
        assert_eq!(s_code, 200);
        assert_eq!(s_json["controller_state"], "running");
        assert_eq!(s_json["system_health"], "healthy");
        assert_eq!(s_json["service_count"], 2);
        assert_eq!(s_json["publication_health"], "nominal");
        assert_eq!(s_json["subscription_health"], "nominal");
        assert_eq!(s_json["services"][0]["id"], "active-svc");
        assert_eq!(s_json["services"][0]["lifecycle_state"], "ready");
        assert_eq!(s_json["services"][1]["id"], "stopped-svc");
        assert_eq!(s_json["services"][1]["lifecycle_state"], "stopped");

        // Simulate unexpected crash of active-svc and verify non-blocking backoff + recovery
        let _ = tokio::process::Command::new("kill")
            .args(["-KILL", &initial_pid])
            .status()
            .await;
        let t0 = Instant::now();
        let deadline = t0 + std::time::Duration::from_secs(5);
        while Instant::now() < deadline {
            reconciler.reconcile_at(t0).await;
            if registry.get_service("active-svc").unwrap().state == ServiceState::Pending {
                break;
            }
            tokio::task::yield_now().await;
        }
        let pending = registry.get_service("active-svc").unwrap();
        assert_eq!(pending.state, ServiceState::Pending);
        assert_eq!(pending.total_restart_count, 1);

        reconciler
            .reconcile_at(t0 + std::time::Duration::from_secs(2))
            .await;
        let recovered = registry.get_service("active-svc").unwrap();
        assert_eq!(recovered.state, ServiceState::Ready);
        assert_eq!(recovered.total_restart_count, 1);
        assert_ne!(
            recovered.current_handle.as_deref(),
            Some(initial_pid.as_str())
        );

        // Verify graceful reverse-dependency shutdown and /ready returning 503 when Stopped
        assert!(shutdown_services(started, &reconciler).await);
        assert_eq!(registry.controller_state(), ControllerState::Stopped);
        assert!(registry.active_handle("active-svc").is_none());
        let (post_r_code, post_r_json) = http_get_json(port, "/ready").await;
        assert_eq!(post_r_code, 503);
        assert_eq!(post_r_json["state"], "stopped");

        server_handle.abort();
    }

    #[tokio::test]
    async fn start_services_skips_launch_when_shutdown_requested_before_start() {
        let registry = Arc::new(ServiceRegistry::new());
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let reconciler = Arc::new(Reconciler::new(
            Arc::clone(&registry),
            Arc::clone(&health_engine),
            1,
        ));

        reconciler.request_shutdown();
        assert!(registry.is_shutting_down());
        assert_eq!(registry.controller_state(), ControllerState::Draining);

        let defs = vec![ServiceDefinition {
            id: "should-not-start".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            command: Some(vec!["30".to_string()]),
            ..Default::default()
        }];
        let started = start_services(defs, &registry, &reconciler, None).await;
        assert!(started.is_empty());
        assert!(registry.is_shutting_down());
        assert_eq!(registry.controller_state(), ControllerState::Draining);
        assert!(registry.get_service("should-not-start").is_none());
    }
}
