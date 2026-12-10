//! Operational Hypertext Transfer Protocol (HTTP) health and status probe server.

use crate::config::{DesiredState, RuntimeType};
use crate::health::models::SystemHealthState;
use crate::registry::{
    ControllerState, DEFAULT_FUNCTIONAL_STATUS_TTL_SECS, DEFAULT_MAX_PROBE_AGE_SECS,
    FunctionalStatusState, ReadinessBasis, ReadinessState, ServiceRecord, ServiceRegistry,
    ServiceState,
};
use axum::{Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Shared state for the HTTP health server.
#[derive(Clone)]
pub struct HealthServerState {
    /// Reference to the active service registry.
    pub registry: Arc<ServiceRegistry>,
    /// Instant when controller started.
    pub start_time: Instant,
}

/// Per-service operational status view returned inside [`ControllerStatusResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceStatusView {
    /// Unique service identifier.
    pub id: String,
    /// Configured runtime adapter (`"binary"`, `"container"`, `"systemd"`, or `"http"`).
    pub runtime: RuntimeType,
    /// Configured desired execution state (`"running"` or `"stopped"`).
    pub desired_state: DesiredState,
    /// Current authoritative controller lifecycle state.
    pub lifecycle_state: ServiceState,
    /// Active process, container, or unit handle if running.
    pub current_handle: Option<String>,
    /// Monotonic launch generation counter.
    pub launch_generation: u64,
    /// Readiness evaluation mechanism (`"runtime-only"` or `"http-probe"`).
    pub readiness_basis: ReadinessBasis,
    /// Evaluated operational readiness (`"not-ready"`, `"ready"`, or `"stale"`).
    pub readiness_state: ReadinessState,
    /// Milliseconds elapsed since the most recent runtime or readiness observation.
    pub observation_age_ms: Option<u64>,
    /// Automatic restart count within the current recovery episode.
    pub episode_restart_count: u32,
    /// Cumulative automatic restart count across the controller run.
    pub total_restart_count: u32,
    /// Exit code of the most recent process or container termination.
    pub last_exit_code: Option<i32>,
    /// Most recent failure diagnostic reason if any.
    pub failure_reason: Option<String>,
    /// Effective Layer 2 functional status (`"unobserved"`, `"nominal"`, `"degraded"`, `"failed"`, or `"stale"`).
    pub functional_status: FunctionalStatusState,
    /// Milliseconds elapsed since the most recent external functional status observation, if any.
    pub functional_status_age_ms: Option<u64>,
}

impl ServiceStatusView {
    /// Project a [`ServiceRecord`] into a serializable [`ServiceStatusView`] at `now`.
    #[must_use]
    pub fn from_record(record: &ServiceRecord, now: Instant) -> Self {
        let max_age = Duration::from_secs(DEFAULT_MAX_PROBE_AGE_SECS);
        let functional_ttl = Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS);
        Self {
            id: record.definition.id.clone(),
            runtime: record.definition.runtime,
            desired_state: record.desired_state,
            lifecycle_state: record.state,
            current_handle: record.current_handle.clone(),
            launch_generation: record.launch_generation,
            readiness_basis: record.readiness.basis,
            readiness_state: record.readiness_state(now, max_age),
            observation_age_ms: record.observation_age_ms(now),
            episode_restart_count: record.episode_restart_count,
            total_restart_count: record.total_restart_count,
            last_exit_code: record.last_exit_code,
            failure_reason: record.failure_reason.clone(),
            functional_status: record.effective_functional_status(now, functional_ttl),
            functional_status_age_ms: record
                .definition
                .expects_oms_status()
                .then(|| record.functional_status_age_ms(now))
                .flatten(),
        }
    }
}

/// Status payload returned by the `/status` endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControllerStatusResponse {
    /// Controller binary version.
    pub version: String,
    /// Unique controller execution run identifier.
    pub run_id: String,
    /// Controller uptime in seconds.
    pub uptime_seconds: u64,
    /// Layer 1 controller lifecycle state in canonical kebab-case.
    pub controller_state: ControllerState,
    /// Combined Layer 1 + Layer 2 aggregated system health (`"healthy"`, `"degraded"`, or `"faulted"`).
    pub system_health: SystemHealthState,
    /// Number of registered services.
    pub service_count: usize,
    /// Outbound status publication health (`"nominal"` or `"degraded"`).
    pub publication_health: String,
    /// Inbound OWP status subscription health (`"nominal"` or `"degraded"`).
    pub subscription_health: String,
    /// Per-service operational status records sorted by service `id`.
    pub services: Vec<ServiceStatusView>,
}

impl ControllerStatusResponse {
    /// Build a snapshot of controller and per-service operational status at `now`.
    #[must_use]
    pub fn from_registry(registry: &ServiceRegistry, start_time: Instant, now: Instant) -> Self {
        let mut services = registry.map_services(|rec| ServiceStatusView::from_record(rec, now));
        services.sort_by(|a, b| a.id.cmp(&b.id));
        let publication_health = if registry.is_publication_degraded() {
            "degraded"
        } else {
            "nominal"
        };
        let subscription_health = if registry.is_subscription_degraded() {
            "degraded"
        } else {
            "nominal"
        };
        let functional_ttl = Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS);
        Self {
            version: env!("CARGO_PKG_VERSION").to_string(),
            run_id: registry.run_id().to_string(),
            uptime_seconds: now.saturating_duration_since(start_time).as_secs(),
            controller_state: registry.controller_state(),
            system_health: registry.evaluate_system_health_at(now, functional_ttl),
            service_count: services.len(),
            publication_health: publication_health.to_string(),
            subscription_health: subscription_health.to_string(),
            services,
        }
    }
}

async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({"status": "ok"})))
}

/// Evaluate the `/ready` HTTP status code and JSON payload for `controller_state`.
#[must_use]
pub fn evaluate_readiness(controller_state: ControllerState) -> (StatusCode, serde_json::Value) {
    if controller_state.is_active_management() {
        (
            StatusCode::OK,
            serde_json::json!({
                "status": "ready",
                "state": controller_state.as_str(),
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            serde_json::json!({
                "status": "not_ready",
                "state": controller_state.as_str(),
                "reason": format!("controller is in '{}' phase", controller_state.as_str()),
            }),
        )
    }
}

async fn ready_handler(State(state): State<HealthServerState>) -> impl IntoResponse {
    let (code, payload) = evaluate_readiness(state.registry.controller_state());
    (code, Json(payload))
}

async fn status_handler(State(state): State<HealthServerState>) -> impl IntoResponse {
    let now = Instant::now();
    let response = ControllerStatusResponse::from_registry(&state.registry, state.start_time, now);
    (StatusCode::OK, Json(response))
}

/// Construct the operational HTTP [`Router`] for `/health`, `/ready`, and `/status`.
pub fn build_health_router(state: HealthServerState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/status", get(status_handler))
        .with_state(state)
}

/// Synchronously probe `GET /health` on `127.0.0.1:{port}` and verify an HTTP/1.x `200` status prefix.
pub fn run_self_health_check(port: u16) -> Result<(), String> {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = Duration::from_secs(2);
    let mut stream = TcpStream::connect_timeout(&addr, timeout)
        .map_err(|e| format!("connect to {addr} failed: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set_write_timeout failed: {e}"))?;

    let req = format!(
        "GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUser-Agent: service-controller-probe\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request failed: {e}"))?;

    // Share one 2s read budget across fragmented TCP reads of the status prefix.
    let deadline = Instant::now() + timeout;
    let mut prefix = [0; b"HTTP/1.1 200 ".len()];
    let mut filled = 0;
    while filled < prefix.len() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("read response timed out".to_owned());
        }
        stream
            .set_read_timeout(Some(remaining))
            .map_err(|e| format!("set_read_timeout failed: {e}"))?;
        match stream.read(&mut prefix[filled..]) {
            Ok(0) => return Err("incomplete HTTP status".to_owned()),
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(format!("read response failed: {e}")),
        }
    }
    if matches!(&prefix, b"HTTP/1.1 200 " | b"HTTP/1.0 200 ") {
        Ok(())
    } else {
        Err(format!(
            "unexpected HTTP status: {}",
            String::from_utf8_lossy(&prefix).trim_end()
        ))
    }
}

/// Start background HTTP server exposing `/health`, `/ready`, and `/status` endpoints.
pub fn start_health_server(
    registry: Arc<ServiceRegistry>,
    health_address: IpAddr,
    port: u16,
) -> tokio::task::JoinHandle<()> {
    let state = HealthServerState {
        registry,
        start_time: Instant::now(),
    };
    let app = build_health_router(state);

    let addr = SocketAddr::new(health_address, port);
    tokio::spawn(async move {
        if let Ok(listener) = tokio::net::TcpListener::bind(addr).await {
            tracing::info!(address = %addr, "Started HTTP self-health probe server");
            let _ = axum::serve(listener, app).await;
        } else {
            tracing::warn!(address = %addr, "Could not bind HTTP self-health probe server port");
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        HealthCheckConfig, InterfacesConfig, LifecycleConfig, OmsInterfaceConfig, RestartPolicy,
        ServiceDefinition,
    };

    fn oms_interfaces(id: &str) -> InterfacesConfig {
        InterfacesConfig {
            oms: Some(OmsInterfaceConfig {
                protocol: Some("owp".to_string()),
                service_id: Some(id.to_string()),
                publish: vec!["ServiceStatus".to_string()],
                subscribe: Vec::new(),
            }),
            mel: None,
        }
    }

    fn assert_layer2_status_rollup(registry: &ServiceRegistry, now: Instant) {
        let (gen2, _) = registry.begin_launch("02-http-mon", now).unwrap();
        assert!(registry.record_start_for_generation("02-http-mon", gen2, "http-1", now));
        assert!(registry.record_ready_for_generation("02-http-mon", gen2, now));
        registry.set_publication_degraded(false);
        registry.set_subscription_degraded(false);
        registry.update_controller_state();

        let stale_at = now + Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS + 1);
        let stale_view = ControllerStatusResponse::from_registry(registry, now, stale_at);
        assert_eq!(stale_view.controller_state, ControllerState::Running);
        assert_eq!(stale_view.system_health, SystemHealthState::Degraded);
        assert_eq!(
            stale_view.services[0].functional_status,
            FunctionalStatusState::Stale
        );

        registry.record_functional_status(
            "01-bin-svc",
            FunctionalStatusState::Failed,
            "INOPERABLE",
            None,
            now,
        );
        let faulted_view = ControllerStatusResponse::from_registry(registry, now, now);
        assert_eq!(faulted_view.controller_state, ControllerState::Running);
        assert_eq!(faulted_view.system_health, SystemHealthState::Faulted);
        assert_eq!(
            faulted_view.services[0].functional_status,
            FunctionalStatusState::Failed
        );
    }

    #[test]
    fn health_server_endpoints_respond() {
        for non_ready in [
            ControllerState::Uninitialized,
            ControllerState::LoadingConfig,
            ControllerState::DiscoveringServices,
            ControllerState::PlanningDeployment,
            ControllerState::Draining,
            ControllerState::Stopped,
        ] {
            let (code, body) = evaluate_readiness(non_ready);
            assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body["status"], "not_ready");
            assert_eq!(body["state"], non_ready.as_str());
        }

        for ready_state in [
            ControllerState::Reconciling,
            ControllerState::Running,
            ControllerState::Degraded,
            ControllerState::Faulted,
        ] {
            let (code, body) = evaluate_readiness(ready_state);
            assert_eq!(code, StatusCode::OK);
            assert_eq!(body["status"], "ready");
            assert_eq!(body["state"], ready_state.as_str());
        }

        let registry = ServiceRegistry::with_run_id("sc-status-test");
        registry.register(ServiceDefinition {
            id: "02-http-mon".to_string(),
            runtime: RuntimeType::Http,
            reference: "http://127.0.0.1:8080/health".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        });
        registry.register(ServiceDefinition {
            id: "01-bin-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::OnFailure,
                ..Default::default()
            },
            interfaces: Some(oms_interfaces("01-bin-svc")),
            ..Default::default()
        });
        let now = Instant::now();
        let (gen1, _) = registry.begin_launch("01-bin-svc", now).unwrap();
        assert!(registry.record_start_for_generation("01-bin-svc", gen1, "pid-42", now));
        registry.record_functional_status(
            "01-bin-svc",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            now,
        );
        registry.set_publication_degraded(true);
        registry.set_subscription_degraded(true);
        registry.update_controller_state();

        let status_at = now + Duration::from_millis(1250);
        let status = ControllerStatusResponse::from_registry(&registry, now, status_at);
        assert_eq!(status.run_id, "sc-status-test");
        assert_eq!(status.controller_state, ControllerState::Degraded);
        assert_eq!(status.system_health, SystemHealthState::Degraded);
        assert_eq!(status.publication_health, "degraded");
        assert_eq!(status.subscription_health, "degraded");
        assert_eq!(status.service_count, 2);
        assert_eq!(status.services[0].id, "01-bin-svc");
        assert_eq!(status.services[0].runtime, RuntimeType::Binary);
        assert_eq!(status.services[0].lifecycle_state, ServiceState::Ready);
        assert_eq!(status.services[0].current_handle.as_deref(), Some("pid-42"));
        assert_eq!(status.services[0].launch_generation, 1);
        assert_eq!(
            status.services[0].readiness_basis,
            ReadinessBasis::RuntimeOnly
        );
        assert_eq!(status.services[0].readiness_state, ReadinessState::Ready);
        assert_eq!(status.services[0].observation_age_ms, Some(1250));
        assert_eq!(
            status.services[0].functional_status,
            FunctionalStatusState::Nominal
        );
        assert_eq!(status.services[0].functional_status_age_ms, Some(1250));
        assert_eq!(status.services[1].id, "02-http-mon");
        assert_eq!(status.services[1].runtime, RuntimeType::Http);
        assert_eq!(
            status.services[1].readiness_basis,
            ReadinessBasis::HttpProbe
        );
        assert_eq!(status.services[1].readiness_state, ReadinessState::NotReady);
        assert_eq!(
            status.services[1].functional_status,
            FunctionalStatusState::Unobserved
        );
        assert_eq!(status.services[1].functional_status_age_ms, None);
        assert_layer2_status_rollup(&registry, now);
    }

    async fn http_get(addr: std::net::SocketAddr, path: &str) -> (u16, String, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        tokio::time::timeout(Duration::from_secs(5), async {
            let mut stream = tokio::net::TcpStream::connect(addr)
                .await
                .expect("connect to live health server");
            let req = format!(
                "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
                addr.port()
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut raw = String::new();
            stream.read_to_string(&mut raw).await.unwrap();
            let (head, body) = raw.split_once("\r\n\r\n").expect("valid HTTP response");
            let status_code = head
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|code| code.parse::<u16>().ok())
                .expect("HTTP status code");
            let content_type = head
                .lines()
                .find_map(|line| {
                    let (k, v) = line.split_once(':')?;
                    k.eq_ignore_ascii_case("content-type")
                        .then(|| v.trim().to_ascii_lowercase())
                })
                .unwrap_or_default();
            (status_code, content_type, body.to_string())
        })
        .await
        .expect("HTTP request to live health server timed out")
    }

    #[tokio::test]
    async fn live_http_routes_and_self_health_check_respond() {
        let registry = Arc::new(ServiceRegistry::with_run_id("sc-live-http-test"));
        registry.register(ServiceDefinition {
            id: "worker-a".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleep".to_string(),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Running,
                restart_policy: RestartPolicy::Always,
                ..Default::default()
            },
            ..Default::default()
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral localhost port");
        let addr = listener.local_addr().unwrap();
        let router = build_health_router(HealthServerState {
            registry: Arc::clone(&registry),
            start_time: Instant::now(),
        });
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let (code, ct, body) = http_get(addr, "/health").await;
        assert_eq!(code, 200);
        assert!(ct.contains("application/json"));
        let health: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(health["status"], "ok");

        // Before entering active management, /ready must return 503 not_ready.
        let (code, ct, body) = http_get(addr, "/ready").await;
        assert_eq!(code, 503);
        assert!(ct.contains("application/json"));
        let not_ready: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(not_ready["status"], "not_ready");

        // Transition into active management and verify /ready -> 200 and /status payload.
        let now = Instant::now();
        let (gen1, _) = registry.begin_launch("worker-a", now).unwrap();
        assert!(registry.record_start_for_generation("worker-a", gen1, "pid-100", now));
        registry.set_controller_state(ControllerState::Running);

        let (code, ct, body) = http_get(addr, "/ready").await;
        assert_eq!(code, 200);
        assert!(ct.contains("application/json"));
        let ready: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(ready["status"], "ready");
        assert_eq!(ready["state"], "running");

        let (code, ct, body) = http_get(addr, "/status").await;
        assert_eq!(code, 200);
        assert!(ct.contains("application/json"));
        let status: ControllerStatusResponse = serde_json::from_str(&body).unwrap();
        assert_eq!(status.run_id, "sc-live-http-test");
        assert_eq!(status.controller_state, ControllerState::Running);
        assert_eq!(status.system_health, SystemHealthState::Healthy);
        assert_eq!(status.publication_health, "nominal");
        assert_eq!(status.subscription_health, "nominal");
        assert_eq!(status.service_count, 1);
        assert_eq!(status.services[0].id, "worker-a");
        assert_eq!(status.services[0].lifecycle_state, ServiceState::Ready);

        // Unknown route must return 404.
        let (code, _, _) = http_get(addr, "/nonexistent").await;
        assert_eq!(code, 404);

        // Synchronous container HEALTHCHECK client must succeed against the live listener.
        let port = addr.port();
        tokio::task::spawn_blocking(move || run_self_health_check(port))
            .await
            .unwrap()
            .expect("run_self_health_check should pass against live /health");

        // Negative path: probe must return Err against an unbound port.
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);
        assert!(
            tokio::task::spawn_blocking(move || run_self_health_check(closed_port))
                .await
                .unwrap()
                .is_err()
        );

        server.abort();
    }
}
