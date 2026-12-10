//! Service state definitions and thread-safe registry.

use crate::adapters::RuntimeObservation;
use crate::config::{DesiredState, RestartPolicy, RuntimeType, ServiceDefinition};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_HANDLE_HISTORY: usize = 20;
const MAX_LIFECYCLE_EVENTS: usize = 256;
const MAX_REASON_LEN: usize = 1024;
const EPISODE_RESET_READY_SECS: u64 = 60;
/// Maximum age in seconds before an `http-probe` readiness observation is classified as stale.
pub const DEFAULT_MAX_PROBE_AGE_SECS: u64 = 6;
/// Maximum age in seconds before an external OMS/UCI `functional_status` observation expires from
/// aggregated health evaluation without triggering lifecycle restarts.
pub const DEFAULT_FUNCTIONAL_STATUS_TTL_SECS: u64 = 60;
static NEXT_RUN_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Internal lifecycle state of a service managed by the service controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ServiceState {
    /// Service declaration is known but not registered in active execution plan.
    Unregistered,
    /// Service is registered and waiting for launch.
    #[default]
    Registered,
    /// Service execution is pending prerequisite dependencies or retry backoff.
    Pending,
    /// Service process or container is launching.
    Starting,
    /// Service process or container is actively running awaiting readiness verification.
    Running,
    /// Service is running and verified ready.
    Ready,
    /// Service functionality or dependency state is partially degraded.
    Degraded,
    /// Service process or container is gracefully shutting down.
    Stopping,
    /// Service has been shut down cleanly.
    Stopped,
    /// Service execution or health check has failed.
    Failed,
    /// Service runtime state cannot be determined due to observation errors.
    Unknown,
}

impl ServiceState {
    /// Return the canonical kebab-case string representation of the service state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unregistered => "unregistered",
            Self::Registered => "registered",
            Self::Pending => "pending",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Ready => "ready",
            Self::Degraded => "degraded",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for ServiceState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Top-level operational lifecycle state of the service controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ControllerState {
    /// Controller initialized, awaiting configuration loading.
    #[default]
    Uninitialized,
    /// Loading `service.yaml` definitions.
    LoadingConfig,
    /// Discovering services and validating interfaces.
    DiscoveringServices,
    /// Planning deployment order and resource allocation.
    PlanningDeployment,
    /// Reconciling desired service state with observed state.
    Reconciling,
    /// All desired-running services are ready and operating nominally.
    Running,
    /// System is operating in a degraded state due to partial service or observation failures.
    Degraded,
    /// System is draining services for controlled shutdown.
    Draining,
    /// All services and controller are stopped.
    Stopped,
    /// Unrecoverable fault in system execution.
    Faulted,
}

impl ControllerState {
    /// Return the canonical kebab-case string representation of the controller state.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uninitialized => "uninitialized",
            Self::LoadingConfig => "loading-config",
            Self::DiscoveringServices => "discovering-services",
            Self::PlanningDeployment => "planning-deployment",
            Self::Reconciling => "reconciling",
            Self::Running => "running",
            Self::Degraded => "degraded",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Faulted => "faulted",
        }
    }

    /// Return whether the controller is in an active service-management phase
    /// (`Reconciling`, `Running`, `Degraded`, or `Faulted`) where `/ready` returns `200 OK`.
    #[must_use]
    pub const fn is_active_management(self) -> bool {
        matches!(
            self,
            Self::Reconciling | Self::Running | Self::Degraded | Self::Faulted
        )
    }
}

impl std::fmt::Display for ControllerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Scope of a structured lifecycle state transition event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LifecycleEventScope {
    /// Top-level controller state transition (`ControllerState`).
    Controller,
    /// Per-service lifecycle state transition (`ServiceState`).
    Service,
}

impl LifecycleEventScope {
    /// Return the canonical string representation (`"controller"` or `"service"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Controller => "controller",
            Self::Service => "service",
        }
    }
}

/// Structured lifecycle transition event emitted on every accepted controller or service state change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleEvent {
    /// Unique identifier for the current controller execution run.
    pub run_id: String,
    /// Strictly monotonic 1-indexed sequence number across all lifecycle transitions in this run.
    pub sequence: u64,
    /// RFC-3339 UTC timestamp when the transition was recorded.
    pub timestamp_utc: String,
    /// Elapsed milliseconds since controller registry initialization.
    pub elapsed_ms: u64,
    /// Event scope (`Controller` or `Service`).
    pub scope: LifecycleEventScope,
    /// Service identifier (`None` for controller-level transitions).
    pub service_id: Option<String>,
    /// Configured runtime adapter name (`None` for controller-level transitions).
    pub runtime: Option<String>,
    /// Service launch generation (`None` for controller-level transitions).
    pub launch_generation: Option<u64>,
    /// Active or most recent runtime handle (`None` for controller-level transitions or pre-launch).
    pub handle: Option<String>,
    /// Active asynchronous operation identifier if applicable.
    pub operation_id: Option<u64>,
    /// Previous lifecycle state in canonical kebab-case.
    pub previous_state: String,
    /// New lifecycle state in canonical kebab-case.
    pub new_state: String,
    /// Human-readable transition cause.
    pub cause: String,
    /// Process or container exit code associated with the transition, if any.
    pub exit_code: Option<i32>,
    /// Outcome classification (`"transitioned"`, `"ready"`, `"recovered"`, `"degraded"`, `"stopped"`, or `"failed"`).
    pub outcome: String,
}

struct ServiceTransition {
    service_id: String,
    runtime: RuntimeType,
    launch_generation: u64,
    handle: Option<String>,
    operation_id: Option<u64>,
    previous_state: ServiceState,
    new_state: ServiceState,
    cause: String,
    exit_code: Option<i32>,
    is_recovery: bool,
}

pub(crate) fn format_utc_now_rfc3339() -> String {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let total_secs = dur.as_secs();
    let millis = dur.subsec_millis();
    let days = i64::try_from(total_secs / 86_400).unwrap_or(0);
    let secs_of_day = total_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = u64::try_from(z - era * 146_097).unwrap_or(0);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::try_from(yoe).unwrap_or(0) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn emit_lifecycle_event(event: &LifecycleEvent) {
    let service_id = event.service_id.as_deref();
    let runtime = event.runtime.as_deref();
    let handle = event.handle.as_deref();
    macro_rules! log_event {
        ($macro:ident) => {
            tracing::$macro!(
                target: "service_controller::lifecycle",
                event_type = "lifecycle_transition",
                run_id = %event.run_id,
                sequence = event.sequence,
                timestamp_utc = %event.timestamp_utc,
                elapsed_ms = event.elapsed_ms,
                scope = %event.scope.as_str(),
                service_id,
                runtime,
                launch_generation = event.launch_generation,
                handle,
                operation_id = event.operation_id,
                previous_state = %event.previous_state,
                new_state = %event.new_state,
                cause = %event.cause,
                exit_code = event.exit_code,
                outcome = %event.outcome,
                "Lifecycle state transition recorded"
            )
        };
    }
    match event.outcome.as_str() {
        "failed" => log_event!(error),
        "degraded" => log_event!(warn),
        _ => log_event!(info),
    }
}

/// Basis used to determine whether an executing service has reached [`ServiceState::Ready`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ReadinessBasis {
    /// Readiness is satisfied as soon as runtime execution is confirmed (`Running`).
    #[default]
    RuntimeOnly,
    /// Readiness requires a passing HTTP `2xx` probe against `health_check: { port, path }`.
    HttpProbe,
}

impl ReadinessBasis {
    /// Determine the readiness basis from a [`ServiceDefinition`].
    #[must_use]
    pub const fn from_definition(definition: &ServiceDefinition) -> Self {
        if definition.health_check.port.is_some() && definition.health_check.path.is_some() {
            Self::HttpProbe
        } else {
            Self::RuntimeOnly
        }
    }

    /// Return the canonical string representation (`"runtime-only"` or `"http-probe"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RuntimeOnly => "runtime-only",
            Self::HttpProbe => "http-probe",
        }
    }
}

/// Evaluated readiness state for operational status reporting (`/status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ReadinessState {
    /// Service is not currently verified ready.
    #[default]
    NotReady,
    /// Service is verified ready with fresh evidence.
    Ready,
    /// HTTP readiness probe evidence is older than the staleness threshold.
    Stale,
}

impl ReadinessState {
    /// Return the canonical string representation (`"not-ready"`, `"ready"`, or `"stale"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotReady => "not-ready",
            Self::Ready => "ready",
            Self::Stale => "stale",
        }
    }
}

/// Compute the canonical recovery backoff delay (`2, 4, 8, 16, 30` seconds) for a 1-indexed retry attempt.
#[must_use]
pub const fn retry_backoff_duration(attempt: u32) -> Duration {
    let secs = match attempt {
        0 | 1 => 2,
        2 => 4,
        3 => 8,
        4 => 16,
        _ => 30,
    };
    Duration::from_secs(secs)
}

/// Readiness probe and verification tracking for a service instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadinessRecord {
    /// Mechanism used to evaluate readiness (`RuntimeOnly` or `HttpProbe`).
    pub basis: ReadinessBasis,
    /// Whether the service is currently verified ready.
    pub ready: bool,
    /// Whether the current launch generation has reached [`ServiceState::Ready`] at least once.
    pub reached_ready: bool,
    /// Number of consecutive HTTP readiness probe failures.
    pub consecutive_failures: u32,
    /// Monotonic timestamp of the most recent readiness evaluation or probe.
    pub last_probe_at: Option<Instant>,
    /// Monotonic timestamp when the current uninterrupted stay in [`ServiceState::Ready`] began.
    pub ready_since: Option<Instant>,
}

impl ReadinessRecord {
    /// Create a new unverified readiness record for `basis`.
    #[must_use]
    pub const fn new(basis: ReadinessBasis) -> Self {
        Self {
            basis,
            ready: false,
            reached_ready: false,
            consecutive_failures: 0,
            last_probe_at: None,
            ready_since: None,
        }
    }

    const fn reset(&mut self) {
        self.ready = false;
        self.reached_ready = false;
        self.consecutive_failures = 0;
        self.last_probe_at = None;
        self.ready_since = None;
    }
}

/// Latest runtime adapter observation and timestamp for a managed service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeObservationRecord {
    /// Observed runtime execution status (`Running`, `Stopped`, or `Unknown`).
    pub observation: RuntimeObservation,
    /// Monotonic timestamp when the observation was recorded.
    pub observed_at: Instant,
}

/// Normalized application-reported functional health status (ingested via OMS/UCI).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum FunctionalStatusState {
    /// No external functional status has been observed.
    #[default]
    Unobserved,
    /// Service reported nominal/healthy functional status.
    Nominal,
    /// Service reported degraded/caution/warning functional status.
    Degraded,
    /// Service reported failed/faulted functional status.
    Failed,
    /// Opted-in service has not reported fresh functional status within the staleness window.
    Stale,
}

impl FunctionalStatusState {
    /// Return the canonical string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unobserved => "unobserved",
            Self::Nominal => "nominal",
            Self::Degraded => "degraded",
            Self::Failed => "failed",
            Self::Stale => "stale",
        }
    }
}

/// Application-level functional status record reported over OMS/UCI, stored separately from controller lifecycle state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionalStatusRecord {
    /// Normalized functional status classification.
    pub state: FunctionalStatusState,
    /// Raw status string reported by the service.
    pub raw_status: String,
    /// Optional diagnostic reason or detail string.
    pub reason: Option<String>,
    /// Monotonic timestamp when the status payload was ingested.
    pub updated_at: Instant,
}

/// Recorded metadata, handle history, observations, and lifecycle state for a managed service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceRecord {
    /// Immutable `service.yaml` configuration definition shared via [`Arc`].
    pub definition: Arc<ServiceDefinition>,
    /// Desired execution state (`Running` or `Stopped`).
    pub desired_state: DesiredState,
    /// Authoritative controller lifecycle state.
    pub state: ServiceState,
    /// Active process handle, container identifier, or systemd unit name.
    pub current_handle: Option<String>,
    /// Bounded history of previous container or process identifiers.
    pub previous_handles: Vec<String>,
    /// Monotonic launch generation incremented on each launch attempt.
    pub launch_generation: u64,
    /// Active asynchronous operation identifier for stale-completion protection.
    pub active_operation_id: Option<u64>,
    /// Latest runtime adapter execution observation and timestamp.
    pub runtime_observation: Option<RuntimeObservationRecord>,
    /// Readiness verification basis and probe state.
    pub readiness: ReadinessRecord,
    /// Optional external OMS/UCI application functional status (`None` / unobserved by default).
    pub functional_status: Option<FunctionalStatusRecord>,
    /// Deadline by which a launching service must reach [`ServiceState::Ready`].
    pub startup_deadline: Option<Instant>,
    /// Earliest monotonic instant at which a failed service may next be retried.
    pub next_retry_at: Option<Instant>,
    /// Exit code of last process or container termination.
    pub last_exit_code: Option<i32>,
    /// Whether the most recent launch generation reached `Ready` and then exited cleanly with code `0`.
    pub completed_cleanly: bool,
    /// Last error or failure details.
    pub failure_reason: Option<String>,
    /// Number of automatic restart attempts in the current recovery episode (resets after 60s in `Ready`).
    pub episode_restart_count: u32,
    /// Total cumulative automatic restarts across the lifetime of the controller run.
    pub total_restart_count: u32,
}

impl ServiceRecord {
    /// Return the active container or process handle reference if present.
    #[must_use]
    pub fn handle(&self) -> Option<&str> {
        self.current_handle.as_deref()
    }

    /// Return whether a desired-running service is satisfied in its current state.
    #[must_use]
    pub fn is_desired_state_satisfied(&self) -> bool {
        match self.desired_state {
            DesiredState::Stopped => matches!(self.state, ServiceState::Stopped),
            DesiredState::Running => match self.state {
                ServiceState::Ready => true,
                ServiceState::Stopped => {
                    self.completed_cleanly
                        && matches!(
                            self.definition.lifecycle.restart_policy,
                            RestartPolicy::Never | RestartPolicy::OnFailure
                        )
                        && matches!(self.last_exit_code, Some(0))
                }
                _ => false,
            },
        }
    }

    /// Return the age in milliseconds of the most recent runtime or readiness observation at `now`.
    #[must_use]
    pub fn observation_age_ms(&self, now: Instant) -> Option<u64> {
        let latest = match (
            self.runtime_observation.as_ref().map(|r| r.observed_at),
            self.readiness.last_probe_at,
        ) {
            (Some(rt), Some(pr)) => Some(if rt > pr { rt } else { pr }),
            (Some(rt), None) => Some(rt),
            (None, Some(pr)) => Some(pr),
            (None, None) => None,
        }?;
        u64::try_from(now.saturating_duration_since(latest).as_millis()).ok()
    }

    /// Return the age in milliseconds of the most recent external functional status observation at `now`.
    #[must_use]
    pub fn functional_status_age_ms(&self, now: Instant) -> Option<u64> {
        let updated_at = self.functional_status.as_ref()?.updated_at;
        u64::try_from(now.saturating_duration_since(updated_at).as_millis()).ok()
    }

    /// Return whether a recorded external functional status observation is older than `max_age` at `now`.
    #[must_use]
    pub fn is_functional_status_stale(&self, now: Instant, max_age: Duration) -> bool {
        self.functional_status
            .as_ref()
            .is_some_and(|f| now.saturating_duration_since(f.updated_at) > max_age)
    }

    /// Compute the effective Layer 2 functional status at `now` with freshness window `max_age`.
    ///
    /// Non-opted-in services always evaluate to [`FunctionalStatusState::Unobserved`]. For opted-in
    /// services, stale `Degraded` and `Failed` observations remain sticky, while stale `Nominal`
    /// (or missing telemetry after remaining `Ready` longer than `max_age`) evaluates to `Stale`.
    #[must_use]
    pub fn effective_functional_status(
        &self,
        now: Instant,
        max_age: Duration,
    ) -> FunctionalStatusState {
        if !self.definition.expects_oms_status() {
            return FunctionalStatusState::Unobserved;
        }
        self.functional_status.as_ref().map_or_else(
            || {
                if self.state == ServiceState::Ready
                    && self
                        .readiness
                        .ready_since
                        .is_some_and(|since| now.saturating_duration_since(since) > max_age)
                {
                    FunctionalStatusState::Stale
                } else {
                    FunctionalStatusState::Unobserved
                }
            },
            |rec| {
                if now.saturating_duration_since(rec.updated_at) > max_age {
                    match rec.state {
                        FunctionalStatusState::Nominal
                        | FunctionalStatusState::Unobserved
                        | FunctionalStatusState::Stale => FunctionalStatusState::Stale,
                        FunctionalStatusState::Degraded => FunctionalStatusState::Degraded,
                        FunctionalStatusState::Failed => FunctionalStatusState::Failed,
                    }
                } else {
                    rec.state
                }
            },
        )
    }

    /// Return whether an `http-probe` service's readiness evidence is older than `max_age` at `now`.
    #[must_use]
    pub fn is_probe_stale(&self, now: Instant, max_age: Duration) -> bool {
        if self.readiness.basis != ReadinessBasis::HttpProbe {
            return false;
        }
        self.readiness
            .last_probe_at
            .is_some_and(|last| now.saturating_duration_since(last) > max_age)
    }

    /// Compute the operational readiness classification (`Ready`, `NotReady`, or `Stale`) at `now`.
    #[must_use]
    pub fn readiness_state(&self, now: Instant, max_probe_age: Duration) -> ReadinessState {
        if self.is_probe_stale(now, max_probe_age)
            && matches!(
                self.state,
                ServiceState::Running
                    | ServiceState::Ready
                    | ServiceState::Degraded
                    | ServiceState::Unknown
            )
        {
            ReadinessState::Stale
        } else if self.readiness.ready {
            ReadinessState::Ready
        } else {
            ReadinessState::NotReady
        }
    }

    fn archive_current_handle(&mut self) {
        if let Some(old) = self.current_handle.take()
            && !self.previous_handles.contains(&old)
        {
            self.previous_handles.push(old);
            if self.previous_handles.len() > MAX_HANDLE_HISTORY {
                self.previous_handles.remove(0);
            }
        }
    }

    fn transition_from(
        &self,
        previous_state: ServiceState,
        handle: Option<String>,
        operation_id: Option<u64>,
        cause: impl Into<String>,
        exit_code: Option<i32>,
    ) -> Option<ServiceTransition> {
        let is_recovery = matches!(
            previous_state,
            ServiceState::Failed
                | ServiceState::Degraded
                | ServiceState::Unknown
                | ServiceState::Pending
        ) || self.episode_restart_count > 0;
        (previous_state != self.state).then(|| ServiceTransition {
            service_id: self.definition.id.clone(),
            runtime: self.definition.runtime,
            launch_generation: self.launch_generation,
            handle,
            operation_id,
            previous_state,
            new_state: self.state,
            cause: cause.into(),
            exit_code,
            is_recovery,
        })
    }

    fn transition_current(
        &self,
        previous_state: ServiceState,
        cause: impl Into<String>,
    ) -> Option<ServiceTransition> {
        self.transition_from(
            previous_state,
            self.current_handle.clone(),
            self.active_operation_id,
            cause,
            self.last_exit_code,
        )
    }
}

fn truncate_reason(s: String) -> String {
    if s.len() > MAX_REASON_LEN {
        let boundary = s.floor_char_boundary(MAX_REASON_LEN);
        format!("{}... (truncated)", &s[..boundary])
    } else {
        s
    }
}

/// Thread-safe registry mapping service IDs to service records.
pub struct ServiceRegistry {
    services: DashMap<String, ServiceRecord>,
    controller_state: RwLock<ControllerState>,
    shutdown_locked: RwLock<bool>,
    publication_degraded: AtomicBool,
    subscription_degraded: AtomicBool,
    next_operation_id: AtomicU64,
    run_id: String,
    started_at: Instant,
    next_event_sequence: AtomicU64,
    events: Mutex<VecDeque<LifecycleEvent>>,
    state_notify: tokio::sync::Notify,
}

impl Default for ServiceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ServiceRegistry {
    /// Create a new empty service registry with an automatically generated `run_id`.
    #[must_use]
    pub fn new() -> Self {
        let seq = NEXT_RUN_COUNTER.fetch_add(1, Ordering::Relaxed);
        let run_id = format!("sc-{}-{seq:04x}", std::process::id());
        Self::with_run_id(run_id)
    }

    /// Create a new empty service registry with an explicit `run_id`.
    #[must_use]
    pub fn with_run_id(run_id: impl Into<String>) -> Self {
        Self {
            services: DashMap::new(),
            controller_state: RwLock::new(ControllerState::Uninitialized),
            shutdown_locked: RwLock::new(false),
            publication_degraded: AtomicBool::new(false),
            subscription_degraded: AtomicBool::new(false),
            next_operation_id: AtomicU64::new(1),
            run_id: run_id.into(),
            started_at: Instant::now(),
            next_event_sequence: AtomicU64::new(1),
            events: Mutex::new(VecDeque::with_capacity(MAX_LIFECYCLE_EVENTS)),
            state_notify: tokio::sync::Notify::new(),
        }
    }

    /// Return the unique run identifier for this registry instance.
    #[must_use]
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Return the elapsed uptime since this controller registry was initialized.
    #[must_use]
    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    /// Return the notification primitive signaled whenever service lifecycle or functional state changes.
    #[must_use]
    pub const fn state_notify(&self) -> &tokio::sync::Notify {
        &self.state_notify
    }

    /// Resolve a managed service's canonical registry identifier by matching its
    /// [`ServiceDefinition::effective_oms_service_id`] (opted-in services only, exact match).
    #[must_use]
    pub fn resolve_service_id_by_oms_id(&self, oms_service_id: &str) -> Option<String> {
        self.services
            .iter()
            .find(|entry| {
                entry.value().definition.effective_oms_service_id() == Some(oms_service_id)
            })
            .map(|entry| entry.key().clone())
    }

    /// Return a chronological snapshot of recent structured lifecycle state transition events.
    #[must_use]
    pub fn lifecycle_events(&self) -> Vec<LifecycleEvent> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn push_and_emit_event(&self, mut event: LifecycleEvent) {
        {
            let mut guard = self
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            event.sequence = self.next_event_sequence.fetch_add(1, Ordering::Relaxed);
            event.timestamp_utc = format_utc_now_rfc3339();
            event.elapsed_ms = self.elapsed_ms();
            if guard.len() >= MAX_LIFECYCLE_EVENTS {
                guard.pop_front();
            }
            guard.push_back(event.clone());
        }
        emit_lifecycle_event(&event);
        self.state_notify.notify_waiters();
    }

    fn record_controller_transition(
        &self,
        previous_state: ControllerState,
        new_state: ControllerState,
        cause: impl Into<String>,
    ) {
        let outcome = match new_state {
            ControllerState::Faulted => "failed",
            ControllerState::Degraded => "degraded",
            ControllerState::Stopped => "stopped",
            ControllerState::Running
                if matches!(
                    previous_state,
                    ControllerState::Degraded | ControllerState::Faulted
                ) =>
            {
                "recovered"
            }
            _ => "transitioned",
        };
        self.push_and_emit_event(LifecycleEvent {
            run_id: self.run_id.clone(),
            sequence: 0,
            timestamp_utc: String::new(),
            elapsed_ms: 0,
            scope: LifecycleEventScope::Controller,
            service_id: None,
            runtime: None,
            launch_generation: None,
            handle: None,
            operation_id: None,
            previous_state: previous_state.as_str().to_string(),
            new_state: new_state.as_str().to_string(),
            cause: cause.into(),
            exit_code: None,
            outcome: outcome.to_string(),
        });
    }

    fn record_service_transition(&self, transition: ServiceTransition) {
        let outcome = match transition.new_state {
            ServiceState::Failed => "failed",
            ServiceState::Degraded | ServiceState::Unknown => "degraded",
            ServiceState::Stopped => "stopped",
            ServiceState::Ready if transition.is_recovery => "recovered",
            ServiceState::Ready => "ready",
            _ => "transitioned",
        };
        self.push_and_emit_event(LifecycleEvent {
            run_id: self.run_id.clone(),
            sequence: 0,
            timestamp_utc: String::new(),
            elapsed_ms: 0,
            scope: LifecycleEventScope::Service,
            service_id: Some(transition.service_id),
            runtime: Some(transition.runtime.as_str().to_string()),
            launch_generation: Some(transition.launch_generation),
            handle: transition.handle,
            operation_id: transition.operation_id,
            previous_state: transition.previous_state.as_str().to_string(),
            new_state: transition.new_state.as_str().to_string(),
            cause: transition.cause,
            exit_code: transition.exit_code,
            outcome: outcome.to_string(),
        });
    }

    fn emit_optional_transition(&self, transition: Option<ServiceTransition>) {
        if let Some(t) = transition {
            self.record_service_transition(t);
        }
    }

    fn finish_service_transition<G>(&self, guard: G, transition: Option<ServiceTransition>) {
        drop(guard);
        self.emit_optional_transition(transition);
    }

    fn allocate_operation_id(&self) -> u64 {
        self.next_operation_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Record whether outbound status publication is currently degraded.
    pub fn set_publication_degraded(&self, degraded: bool) {
        self.publication_degraded.store(degraded, Ordering::Relaxed);
    }

    /// Return whether outbound status publication is currently degraded.
    #[must_use]
    pub fn is_publication_degraded(&self) -> bool {
        self.publication_degraded.load(Ordering::Relaxed)
    }

    /// Record whether inbound OWP status subscription is currently degraded.
    pub fn set_subscription_degraded(&self, degraded: bool) {
        self.subscription_degraded
            .store(degraded, Ordering::Relaxed);
    }

    /// Return whether inbound OWP status subscription is currently degraded.
    #[must_use]
    pub fn is_subscription_degraded(&self) -> bool {
        self.subscription_degraded.load(Ordering::Relaxed)
    }

    /// Get the current top-level controller state.
    #[must_use]
    pub fn controller_state(&self) -> ControllerState {
        *self
            .controller_state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Return whether the controller has entered its shutdown phase (`Draining` or `Stopped`).
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        *self
            .shutdown_locked
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Set the top-level controller state explicitly.
    ///
    /// Setting [`ControllerState::Draining`] or [`ControllerState::Stopped`] locks the controller into shutdown
    /// so non-shutdown transitions cannot overwrite it (including if shutdown ends in [`ControllerState::Faulted`]).
    pub fn set_controller_state(&self, state: ControllerState) {
        let is_shutdown_state = matches!(
            state,
            ControllerState::Draining | ControllerState::Stopped | ControllerState::Faulted
        );
        {
            let mut lock = self
                .shutdown_locked
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *lock && !is_shutdown_state {
                return;
            }
            if matches!(state, ControllerState::Draining | ControllerState::Stopped) {
                *lock = true;
            }
        }
        let cause = match state {
            ControllerState::LoadingConfig => "loading service.yaml definitions",
            ControllerState::DiscoveringServices => {
                "discovering services and validating interfaces"
            }
            ControllerState::PlanningDeployment => {
                "planning topological deployment order and runtime adapters"
            }
            ControllerState::Reconciling => "entering desired-state reconciliation loop",
            ControllerState::Running => "all desired-running services ready",
            ControllerState::Degraded => "controller operating in degraded state",
            ControllerState::Draining => "initiating controlled reverse-dependency shutdown",
            ControllerState::Stopped => "all managed services stopped",
            ControllerState::Faulted => "unrecoverable controller or service fault",
            ControllerState::Uninitialized => "controller reset to uninitialized",
        };
        self.set_computed_controller_state(state, cause);
    }

    fn set_computed_controller_state(&self, state: ControllerState, cause: impl Into<String>) {
        let transition = self.controller_state.write().ok().and_then(|mut guard| {
            let prev = *guard;
            if prev == state {
                None
            } else {
                *guard = state;
                Some(prev)
            }
        });
        if let Some(prev) = transition {
            self.record_controller_transition(prev, state, cause);
        }
    }

    /// Dynamically calculate and update top-level controller state based on registered service records,
    /// preserving explicit controller initialization and draining/stopped phases.
    pub fn update_controller_state(&self) -> ControllerState {
        let is_shutdown_locked = self.is_shutting_down();
        let current_phase = self.controller_state();
        if is_shutdown_locked
            && matches!(
                current_phase,
                ControllerState::Draining | ControllerState::Stopped | ControllerState::Faulted
            )
        {
            return current_phase;
        }

        if self.services.is_empty() {
            if matches!(
                current_phase,
                ControllerState::Uninitialized
                    | ControllerState::LoadingConfig
                    | ControllerState::DiscoveringServices
                    | ControllerState::PlanningDeployment
                    | ControllerState::Faulted
                    | ControllerState::Draining
                    | ControllerState::Stopped
            ) {
                return current_phase;
            }
            self.set_computed_controller_state(
                ControllerState::Uninitialized,
                "no services registered in controller",
            );
            return ControllerState::Uninitialized;
        }

        let mut failed_detail = None;
        let mut has_degraded = false;
        let mut has_unsatisfied = false;
        let mut all_stopped = true;

        for entry in &self.services {
            let s = entry.value();
            if s.state == ServiceState::Failed && failed_detail.is_none() {
                let reason = s.failure_reason.as_deref().unwrap_or("execution failed");
                failed_detail = Some(format!(
                    "service '{}' entered failed state ({reason})",
                    s.definition.id
                ));
            }
            if matches!(s.state, ServiceState::Degraded | ServiceState::Unknown) {
                has_degraded = true;
            }
            if !s.is_desired_state_satisfied() {
                has_unsatisfied = true;
            }
            if s.state != ServiceState::Stopped {
                all_stopped = false;
            }
        }

        let (new_state, cause) = failed_detail.map_or_else(
            || {
                if self.is_publication_degraded() && self.is_subscription_degraded() {
                    (
                        ControllerState::Degraded,
                        "outbound status publication and inbound status subscription are degraded"
                            .to_string(),
                    )
                } else if self.is_publication_degraded() {
                    (
                        ControllerState::Degraded,
                        "outbound status publication is degraded".to_string(),
                    )
                } else if self.is_subscription_degraded() {
                    (
                        ControllerState::Degraded,
                        "inbound status subscription is degraded".to_string(),
                    )
                } else if has_degraded {
                    (
                        ControllerState::Degraded,
                        "one or more managed services are degraded or unknown".to_string(),
                    )
                } else if has_unsatisfied {
                    (
                        ControllerState::Reconciling,
                        "reconciling unsatisfied desired service states".to_string(),
                    )
                } else if all_stopped {
                    (
                        ControllerState::Stopped,
                        "all registered services stopped".to_string(),
                    )
                } else {
                    (
                        ControllerState::Running,
                        "all desired service states satisfied".to_string(),
                    )
                }
            },
            |detail| (ControllerState::Faulted, detail),
        );

        self.set_computed_controller_state(new_state, cause);
        new_state
    }

    /// Register a service definition with initial state derived from its `desired_state`.
    pub fn register(&self, definition: ServiceDefinition) {
        let id = definition.id.clone();
        let runtime = definition.runtime;
        let desired_state = definition.lifecycle.desired_state;
        let initial_state = match desired_state {
            DesiredState::Running => ServiceState::Registered,
            DesiredState::Stopped => ServiceState::Stopped,
        };
        let readiness_basis = ReadinessBasis::from_definition(&definition);

        let record = ServiceRecord {
            definition: Arc::new(definition),
            desired_state,
            state: initial_state,
            current_handle: None,
            previous_handles: Vec::new(),
            launch_generation: 0,
            active_operation_id: None,
            runtime_observation: None,
            readiness: ReadinessRecord::new(readiness_basis),
            functional_status: None,
            startup_deadline: None,
            next_retry_at: None,
            last_exit_code: None,
            completed_cleanly: false,
            failure_reason: None,
            episode_restart_count: 0,
            total_restart_count: 0,
        };
        self.services.insert(id.clone(), record);
        self.record_service_transition(ServiceTransition {
            service_id: id,
            runtime,
            launch_generation: 0,
            handle: None,
            operation_id: None,
            previous_state: ServiceState::Unregistered,
            new_state: initial_state,
            cause: format!("service registered (desired_state={desired_state})"),
            exit_code: None,
            is_recovery: false,
        });
    }

    /// Update the desired execution state of a service, cancelling any pending retry or active launch
    /// operation if transitioning to [`DesiredState::Stopped`].
    pub fn set_desired_state(&self, id: &str, desired_state: DesiredState) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        record.desired_state = desired_state;
        let mut transition = None;
        if desired_state == DesiredState::Stopped {
            record.next_retry_at = None;
            record.startup_deadline = None;
            let op_id = record.active_operation_id.take();
            if matches!(
                record.state,
                ServiceState::Registered | ServiceState::Pending | ServiceState::Failed
            ) && record.current_handle.is_none()
            {
                let prev = record.state;
                record.state = ServiceState::Stopped;
                transition = record.transition_from(
                    prev,
                    None,
                    op_id,
                    "desired_state changed to stopped",
                    record.last_exit_code,
                );
            }
        }
        self.finish_service_transition(record, transition);
        true
    }

    /// Cancel all pending launches and retry timers across registered services upon entering shutdown.
    pub fn cancel_pending_for_shutdown(&self) {
        let mut transitions = Vec::new();
        for mut entry in self.services.iter_mut() {
            let record = entry.value_mut();
            record.next_retry_at = None;
            record.startup_deadline = None;
            let op_id = record.active_operation_id.take();
            if record.current_handle.is_none()
                && matches!(
                    record.state,
                    ServiceState::Registered | ServiceState::Pending
                )
            {
                let prev = record.state;
                record.state = ServiceState::Stopped;
                record.completed_cleanly = false;
                record.readiness.reset();
                if let Some(t) = record.transition_from(
                    prev,
                    None,
                    op_id,
                    "cancelled pending launch for controller shutdown",
                    record.last_exit_code,
                ) {
                    transitions.push(t);
                }
            }
        }
        for t in transitions {
            self.record_service_transition(t);
        }
    }

    /// Begin a new launch attempt for a desired-running service, incrementing `launch_generation`
    /// and returning `(launch_generation, operation_id)`.
    ///
    /// Returns `None` if the controller is shutting down, the service is unregistered, or its
    /// `desired_state` is [`DesiredState::Stopped`].
    pub fn begin_launch(&self, id: &str, now: Instant) -> Option<(u64, u64)> {
        if self.is_shutting_down() {
            return None;
        }
        let mut record = self.services.get_mut(id)?;
        if record.desired_state == DesiredState::Stopped {
            return None;
        }
        let prev = record.state;
        let op_id = self.allocate_operation_id();
        record.launch_generation += 1;
        let generation = record.launch_generation;
        record.active_operation_id = Some(op_id);
        record.state = ServiceState::Starting;
        record.completed_cleanly = false;
        record.next_retry_at = None;
        let timeout_secs = u64::from(record.definition.lifecycle.startup_timeout_seconds);
        record.startup_deadline = Some(now + Duration::from_secs(timeout_secs));
        record.readiness.reset();
        record.functional_status = None;
        let transition = record.transition_current(prev, "beginning service launch");
        drop(record);
        self.emit_optional_transition(transition);
        Some((generation, op_id))
    }

    /// Update the lifecycle state of a service.
    pub fn update_state(&self, id: &str, state: ServiceState) {
        let Some(mut record) = self.services.get_mut(id) else {
            return;
        };
        let prev = record.state;
        if state == ServiceState::Ready {
            let now = Instant::now();
            record.readiness.ready = true;
            record.readiness.reached_ready = true;
            record.readiness.consecutive_failures = 0;
            record.readiness.last_probe_at = Some(now);
            record.readiness.ready_since.get_or_insert(now);
            record.startup_deadline = None;
        } else if matches!(
            state,
            ServiceState::Stopped
                | ServiceState::Failed
                | ServiceState::Starting
                | ServiceState::Pending
                | ServiceState::Registered
        ) {
            record.completed_cleanly = false;
            record.readiness.reset();
        } else {
            record.readiness.ready_since = None;
        }
        if state == ServiceState::Stopping && record.active_operation_id.is_none() {
            record.active_operation_id = Some(self.allocate_operation_id());
        }
        record.state = state;
        let cause = match state {
            ServiceState::Stopping => "initiating graceful service shutdown",
            ServiceState::Ready => "service marked ready",
            ServiceState::Degraded => "service marked degraded",
            ServiceState::Failed => "service marked failed",
            ServiceState::Stopped => "service marked stopped",
            _ => "direct service state update",
        };
        let transition = record.transition_current(prev, cause);
        self.finish_service_transition(record, transition);
    }

    /// Record a successful service startup with a generation guard.
    ///
    /// Rejects stale completions if `generation != record.launch_generation`, if `desired_state`
    /// has changed to [`DesiredState::Stopped`], or if the service is stopping/stopped.
    pub fn record_start_for_generation(
        &self,
        id: &str,
        generation: u64,
        new_handle: &str,
        now: Instant,
    ) -> bool {
        let deps_ready = self.are_dependencies_ready(id);
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };

        if self.is_shutting_down()
            || record.desired_state == DesiredState::Stopped
            || record.launch_generation != generation
            || matches!(record.state, ServiceState::Stopping | ServiceState::Stopped)
        {
            return false;
        }

        let prev = record.state;
        let op_id = record.active_operation_id.take();

        if let Some(old) = record.current_handle.take()
            && old != new_handle
            && !record.previous_handles.contains(&old)
        {
            record.previous_handles.push(old);
            if record.previous_handles.len() > MAX_HANDLE_HISTORY {
                record.previous_handles.remove(0);
            }
        }

        let is_container_runtime_only = record.readiness.basis == ReadinessBasis::RuntimeOnly
            && record.definition.runtime == RuntimeType::Container;

        record.current_handle = Some(new_handle.to_string());
        record.completed_cleanly = false;
        record.failure_reason = None;
        record.runtime_observation = Some(RuntimeObservationRecord {
            observation: if is_container_runtime_only {
                RuntimeObservation::Starting {
                    handle: new_handle.to_string(),
                }
            } else {
                RuntimeObservation::Running {
                    handle: new_handle.to_string(),
                }
            },
            observed_at: now,
        });

        let cause = if record.readiness.basis == ReadinessBasis::RuntimeOnly {
            if is_container_runtime_only {
                record.state = ServiceState::Running;
                record.readiness.reset();
                "container runtime started awaiting initial health observation"
            } else {
                record.readiness.ready = true;
                record.readiness.reached_ready = true;
                record.readiness.consecutive_failures = 0;
                record.readiness.last_probe_at = Some(now);
                record.startup_deadline = None;
                if deps_ready {
                    record.state = ServiceState::Ready;
                    record.readiness.ready_since = Some(now);
                    "runtime started and satisfied runtime-only readiness"
                } else {
                    record.state = ServiceState::Degraded;
                    record.readiness.ready_since = None;
                    "runtime started while prerequisite dependency not ready"
                }
            }
        } else {
            record.state = ServiceState::Running;
            record.readiness.reset();
            "runtime started awaiting HTTP readiness verification"
        };

        let transition =
            record.transition_from(prev, Some(new_handle.to_string()), op_id, cause, None);
        self.finish_service_transition(record, transition);

        true
    }

    /// Record a successful service startup with new active handle.
    pub fn record_start(&self, id: &str, new_handle: &str) {
        let now = Instant::now();
        let generation = {
            let Some(mut record) = self.services.get_mut(id) else {
                return;
            };
            if record.desired_state == DesiredState::Stopped {
                return;
            }
            if record.launch_generation == 0 || record.current_handle.is_some() {
                record.launch_generation += 1;
                record.functional_status = None;
            }
            record.launch_generation
        };
        let _ = self.record_start_for_generation(id, generation, new_handle, now);
    }

    /// Record a runtime observation for a specific `launch_generation`, driving transitions into
    /// and out of [`ServiceState::Unknown`] for active services.
    ///
    /// Rejects stale observations if `generation != record.launch_generation` or if the service
    /// is stopping or stopped.
    pub fn record_observation_for_generation(
        &self,
        id: &str,
        generation: u64,
        observation: RuntimeObservation,
        now: Instant,
    ) -> bool {
        let deps_ready = self.are_dependencies_ready(id);
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation
            || matches!(record.state, ServiceState::Stopping | ServiceState::Stopped)
        {
            return false;
        }

        let prev = record.state;
        let mut cause = "";

        match &observation {
            RuntimeObservation::Unknown => {
                if matches!(
                    record.state,
                    ServiceState::Starting
                        | ServiceState::Running
                        | ServiceState::Ready
                        | ServiceState::Degraded
                ) {
                    record.state = ServiceState::Unknown;
                    record.readiness.ready_since = None;
                    cause = "runtime adapter observation returned unknown";
                }
            }
            RuntimeObservation::Starting { .. } => {
                if record.readiness.basis == ReadinessBasis::RuntimeOnly
                    && matches!(
                        record.state,
                        ServiceState::Unknown | ServiceState::Ready | ServiceState::Running
                    )
                {
                    record.state = ServiceState::Running;
                    record.readiness.ready = false;
                    record.readiness.ready_since = None;
                    if prev != ServiceState::Running {
                        cause = "container healthcheck is still in starting phase";
                    }
                }
            }
            RuntimeObservation::Running { .. } => {
                if matches!(record.state, ServiceState::Unknown | ServiceState::Running) {
                    if record.readiness.basis == ReadinessBasis::RuntimeOnly {
                        cause = "runtime observation verified container running and healthy";
                        record.readiness.ready = true;
                        record.readiness.reached_ready = true;
                        record.readiness.last_probe_at = Some(now);
                        record.startup_deadline = None;
                        if deps_ready {
                            record.state = ServiceState::Ready;
                            record.readiness.ready_since.get_or_insert(now);
                        } else {
                            record.state = ServiceState::Degraded;
                            record.readiness.ready_since = None;
                        }
                    } else if record.state == ServiceState::Unknown {
                        cause = "runtime observation recovered from unknown";
                        if !record.readiness.reached_ready {
                            record.state = ServiceState::Running;
                        } else if record.readiness.ready
                            && !record.is_probe_stale(
                                now,
                                Duration::from_secs(DEFAULT_MAX_PROBE_AGE_SECS),
                            )
                            && deps_ready
                        {
                            record.state = ServiceState::Ready;
                            record.readiness.ready_since.get_or_insert(now);
                        } else {
                            record.state = ServiceState::Degraded;
                            record.readiness.ready_since = None;
                        }
                    }
                }
            }
            RuntimeObservation::Unhealthy { .. } | RuntimeObservation::Stopped { .. } => {}
        }

        record.runtime_observation = Some(RuntimeObservationRecord {
            observation,
            observed_at: now,
        });
        let transition = record.transition_current(prev, cause);
        self.finish_service_transition(record, transition);
        true
    }

    /// Record a runtime observation for the current `launch_generation` of `id`.
    pub fn record_observation(
        &self,
        id: &str,
        observation: RuntimeObservation,
        now: Instant,
    ) -> bool {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return false;
        };
        self.record_observation_for_generation(id, generation, observation, now)
    }

    /// Return whether all declared dependencies of service `id` are currently in [`ServiceState::Ready`].
    ///
    /// Returns `false` if `id` is not registered or if any declared dependency is not in [`ServiceState::Ready`].
    #[must_use]
    pub fn are_dependencies_ready(&self, id: &str) -> bool {
        let deps = {
            let Some(record) = self.services.get(id) else {
                return false;
            };
            record.definition.dependencies.clone()
        };
        deps.iter().all(|dep_id| {
            self.services
                .get(dep_id)
                .is_some_and(|dep| dep.state == ServiceState::Ready)
        })
    }

    /// Synchronize an executing service's [`ServiceState::Ready`] vs. [`ServiceState::Degraded`] state
    /// against its declared dependencies and its own readiness status.
    ///
    /// - If `record.state == ServiceState::Ready` and any dependency is no longer [`ServiceState::Ready`],
    ///   transitions `record.state` to [`ServiceState::Degraded`] and clears `ready_since` while preserving
    ///   `readiness.ready` and `readiness.reached_ready`.
    /// - If `record.state == ServiceState::Degraded` and all dependencies are [`ServiceState::Ready`],
    ///   restores [`ServiceState::Ready`] iff the service's own `readiness.ready` is `true`, its probe is
    ///   not stale, and its runtime observation is not [`RuntimeObservation::Unknown`].
    pub fn sync_dependency_degradation(&self, id: &str, now: Instant) -> bool {
        let deps_ready = self.are_dependencies_ready(id);
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };

        if !deps_ready && record.state == ServiceState::Ready {
            let prev = record.state;
            record.state = ServiceState::Degraded;
            record.readiness.ready_since = None;
            let transition = record.transition_current(prev, "prerequisite dependency not ready");
            self.finish_service_transition(record, transition);
            return true;
        }

        if deps_ready
            && record.state == ServiceState::Degraded
            && record.current_handle.is_some()
            && record.readiness.ready
            && !record.is_probe_stale(now, Duration::from_secs(DEFAULT_MAX_PROBE_AGE_SECS))
            && !record
                .runtime_observation
                .as_ref()
                .is_some_and(|obs| matches!(obs.observation, RuntimeObservation::Unknown))
        {
            let prev = record.state;
            record.state = ServiceState::Ready;
            record.readiness.reached_ready = true;
            record.readiness.ready_since.get_or_insert(now);
            let transition =
                record.transition_current(prev, "prerequisite dependencies restored to ready");
            self.finish_service_transition(record, transition);
            return true;
        }

        false
    }

    /// Mark an executing service as [`ServiceState::Ready`] for a specific `launch_generation`
    /// (or [`ServiceState::Degraded`] if its own readiness passes while a dependency is not [`ServiceState::Ready`])
    /// and reset `episode_restart_count` once the service has remained continuously `Ready` for at least 60 seconds.
    pub fn record_ready_for_generation(&self, id: &str, generation: u64, now: Instant) -> bool {
        let deps_ready = self.are_dependencies_ready(id);
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation
            || record.desired_state == DesiredState::Stopped
            || record.current_handle.is_none()
            || matches!(record.state, ServiceState::Stopping | ServiceState::Stopped)
        {
            return false;
        }

        let prev = record.state;
        record.readiness.ready = true;
        record.readiness.reached_ready = true;
        record.readiness.consecutive_failures = 0;
        record.readiness.last_probe_at = Some(now);
        record.startup_deadline = None;

        let cause = if deps_ready {
            let ready_since = *record.readiness.ready_since.get_or_insert(now);
            record.state = ServiceState::Ready;

            if record.episode_restart_count > 0
                && now.saturating_duration_since(ready_since)
                    >= Duration::from_secs(EPISODE_RESET_READY_SECS)
            {
                record.episode_restart_count = 0;
            }
            "readiness verified"
        } else {
            record.readiness.ready_since = None;
            record.state = ServiceState::Degraded;
            "readiness verified while prerequisite dependency not ready"
        };

        let transition = record.transition_current(prev, cause);
        self.finish_service_transition(record, transition);

        true
    }

    /// Mark an executing service as [`ServiceState::Ready`] and reset `episode_restart_count`
    /// once the service has remained continuously `Ready` for at least 60 seconds.
    pub fn record_ready(&self, id: &str, now: Instant) -> bool {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return false;
        };
        self.record_ready_for_generation(id, generation, now)
    }

    /// Check and reset `episode_restart_count` to `0` if the service has been continuously in
    /// [`ServiceState::Ready`] for at least 60 seconds, while preserving `total_restart_count`.
    pub fn maybe_reset_episode_restarts(&self, id: &str, now: Instant) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.state == ServiceState::Ready
            && record.episode_restart_count > 0
            && let Some(since) = record.readiness.ready_since
            && now.saturating_duration_since(since) >= Duration::from_secs(EPISODE_RESET_READY_SECS)
        {
            record.episode_restart_count = 0;
            return true;
        }
        false
    }

    /// Record a failed HTTP readiness probe for a specific `launch_generation`, transitioning
    /// [`ServiceState::Ready`] to [`ServiceState::Degraded`] after 3 consecutive probe failures.
    pub fn record_probe_failure_for_generation(
        &self,
        id: &str,
        generation: u64,
        now: Instant,
    ) -> Option<u32> {
        let mut record = self.services.get_mut(id)?;
        if record.launch_generation != generation
            || record.desired_state == DesiredState::Stopped
            || matches!(record.state, ServiceState::Stopping | ServiceState::Stopped)
        {
            return None;
        }
        let prev = record.state;
        record.readiness.consecutive_failures += 1;
        record.readiness.last_probe_at = Some(now);
        let failures = record.readiness.consecutive_failures;
        if failures >= 3 && matches!(record.state, ServiceState::Ready | ServiceState::Degraded) {
            record.readiness.ready = false;
            record.readiness.ready_since = None;
            record.state = ServiceState::Degraded;
        }
        let transition = record.transition_current(
            prev,
            format!("readiness probe failed {failures} consecutive times"),
        );
        drop(record);
        self.emit_optional_transition(transition);
        Some(failures)
    }

    /// Record a failed HTTP readiness probe on an executing service, transitioning [`ServiceState::Ready`]
    /// to [`ServiceState::Degraded`] after 3 consecutive probe failures.
    pub fn record_probe_failure(&self, id: &str, now: Instant) -> Option<u32> {
        let generation = self.services.get(id)?.launch_generation;
        self.record_probe_failure_for_generation(id, generation, now)
    }

    /// Transition an executing `http-probe` service to [`ServiceState::Degraded`] if its probe
    /// evidence is older than `max_age` at `now`.
    pub fn mark_probe_stale_for_generation(
        &self,
        id: &str,
        generation: u64,
        now: Instant,
        max_age: Duration,
    ) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation
            || record.desired_state == DesiredState::Stopped
            || !matches!(
                record.state,
                ServiceState::Running | ServiceState::Ready | ServiceState::Degraded
            )
            || !record.is_probe_stale(now, max_age)
        {
            return false;
        }

        let prev = record.state;
        record.readiness.ready = false;
        record.readiness.ready_since = None;
        if record.state == ServiceState::Ready || record.readiness.reached_ready {
            record.state = ServiceState::Degraded;
        }
        let transition = record.transition_current(
            prev,
            format!(
                "HTTP readiness probe evidence exceeded staleness threshold ({}s)",
                max_age.as_secs()
            ),
        );
        self.finish_service_transition(record, transition);
        true
    }

    /// Return whether service `id` is eligible to transition from [`ServiceState::Registered`] or
    /// [`ServiceState::Pending`] into [`ServiceState::Starting`] at `now`.
    #[must_use]
    pub fn can_launch(&self, id: &str, now: Instant) -> bool {
        if self.is_shutting_down() || !self.are_dependencies_ready(id) {
            return false;
        }
        let Some(record) = self.services.get(id) else {
            return false;
        };
        record.desired_state == DesiredState::Running
            && matches!(
                record.state,
                ServiceState::Registered | ServiceState::Pending
            )
            && record.next_retry_at.is_none_or(|retry_at| now >= retry_at)
    }

    /// Evaluate restart policy and retry budget for `generation` at `now`, scheduling a non-blocking
    /// retry in [`ServiceState::Pending`] with `next_retry_at` if eligible.
    ///
    /// Returns `Some((episode_restart_count, backoff_duration))` when a retry is scheduled, or `None`
    /// if the policy does not permit a restart or the retry budget (`max_retries`) is exhausted.
    pub fn schedule_retry_for_generation(
        &self,
        id: &str,
        generation: u64,
        max_retries: u32,
        now: Instant,
    ) -> Option<(u32, Duration)> {
        let mut record = self.services.get_mut(id)?;
        if record.launch_generation != generation
            || record.desired_state != DesiredState::Running
            || matches!(record.state, ServiceState::Stopping)
        {
            return None;
        }

        let policy = record.definition.lifecycle.restart_policy;
        let eligible = if record.completed_cleanly {
            policy == RestartPolicy::Always
        } else {
            matches!(policy, RestartPolicy::OnFailure | RestartPolicy::Always)
        };
        if !eligible {
            return None;
        }

        let prev = record.state;
        if record.episode_restart_count >= max_retries {
            let cap_msg = format!("Exceeded maximum restart attempt cap ({max_retries})");
            let reason = match record.failure_reason.take() {
                Some(prior) if !prior.contains("Exceeded maximum restart attempt cap") => {
                    truncate_reason(format!("{prior}; {cap_msg}"))
                }
                _ => cap_msg,
            };
            record.state = ServiceState::Failed;
            record.completed_cleanly = false;
            record.next_retry_at = None;
            record.failure_reason = Some(reason.clone());
            let transition = record.transition_current(prev, reason);
            self.finish_service_transition(record, transition);
            return None;
        }

        record.episode_restart_count += 1;
        record.total_restart_count += 1;
        let attempt = record.episode_restart_count;
        let backoff = retry_backoff_duration(attempt);
        record.state = ServiceState::Pending;
        record.completed_cleanly = false;
        record.next_retry_at = Some(now + backoff);
        let transition = record.transition_current(
            prev,
            format!(
                "scheduled recovery attempt {attempt}/{max_retries} with {}s backoff",
                backoff.as_secs()
            ),
        );
        drop(record);
        self.emit_optional_transition(transition);
        Some((attempt, backoff))
    }

    /// Record an external OMS/UCI application functional status payload without altering controller
    /// lifecycle state (`ServiceRecord::state`) or runtime handles.
    pub fn record_functional_status(
        &self,
        id: &str,
        state: FunctionalStatusState,
        raw_status: impl Into<String>,
        reason: Option<String>,
        now: Instant,
    ) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        let ttl = Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS);
        let prev_effective = record.effective_functional_status(now, ttl);
        let prev_raw_changed = record
            .functional_status
            .as_ref()
            .is_none_or(|prev| prev.state != state);
        let state_changed =
            prev_raw_changed || (record.definition.expects_oms_status() && prev_effective != state);
        record.functional_status = Some(FunctionalStatusRecord {
            state,
            raw_status: raw_status.into(),
            reason: reason.map(truncate_reason),
            updated_at: now,
        });
        drop(record);
        if state_changed {
            self.state_notify.notify_waiters();
        }
        true
    }

    /// Record a service execution failure for a specific `launch_generation`.
    ///
    /// Rejects stale failures if `generation != record.launch_generation`.
    pub fn record_failure_for_generation(
        &self,
        id: &str,
        generation: u64,
        exit_code: Option<i32>,
        reason: Option<String>,
    ) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation {
            return false;
        }
        let prev = record.state;
        let failed_handle = record.current_handle.clone();
        let op_id = record.active_operation_id.take();
        record.archive_current_handle();
        record.state = ServiceState::Failed;
        record.completed_cleanly = false;
        record.startup_deadline = None;
        record.readiness.reset();
        record.functional_status = None;
        record.last_exit_code = exit_code;
        let truncated_reason = reason.map(truncate_reason);
        let cause = truncated_reason
            .clone()
            .unwrap_or_else(|| "service execution failed".to_string());
        record.failure_reason = truncated_reason;
        let transition = record.transition_from(prev, failed_handle, op_id, cause, exit_code);
        self.finish_service_transition(record, transition);
        true
    }

    /// Record a service execution failure.
    pub fn record_failure(&self, id: &str, exit_code: Option<i32>, reason: Option<String>) {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return;
        };
        let _ = self.record_failure_for_generation(id, generation, exit_code, reason);
    }

    /// Record a failed stop or cleanup operation for a specific `launch_generation`,
    /// marking the service [`ServiceState::Failed`] while retaining `current_handle`.
    pub fn record_stop_failure_for_generation(
        &self,
        id: &str,
        generation: u64,
        reason: Option<String>,
    ) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation {
            return false;
        }
        let prev = record.state;
        let op_id = record.active_operation_id.take();
        record.state = ServiceState::Failed;
        record.completed_cleanly = false;
        record.startup_deadline = None;
        record.next_retry_at = None;
        record.readiness.reset();
        let truncated_reason = reason.map(truncate_reason);
        let cause = truncated_reason
            .clone()
            .unwrap_or_else(|| "service stop failed".to_string());
        record.failure_reason = truncated_reason;
        let transition = record.transition_from(
            prev,
            record.current_handle.clone(),
            op_id,
            cause,
            record.last_exit_code,
        );
        self.finish_service_transition(record, transition);
        true
    }

    /// Record a failed stop or cleanup operation while retaining `current_handle`.
    pub fn record_stop_failure(&self, id: &str, reason: Option<String>) {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return;
        };
        let _ = self.record_stop_failure_for_generation(id, generation, reason);
    }

    /// Record a clean `exit_code == Some(0)` completion after the service had already reached
    /// [`ServiceState::Ready`] during `generation`.
    ///
    /// Returns `false` if `generation != record.launch_generation` or if the service had not
    /// reached `Ready` prior to exiting (which constitutes a startup failure rather than a clean completion).
    pub fn record_clean_exit_for_generation(
        &self,
        id: &str,
        generation: u64,
        now: Instant,
    ) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation || !record.readiness.reached_ready {
            return false;
        }
        let prev = record.state;
        let exited_handle = record.current_handle.clone();
        let op_id = record.active_operation_id.take();
        record.archive_current_handle();
        record.state = ServiceState::Stopped;
        record.last_exit_code = Some(0);
        record.completed_cleanly = true;
        record.failure_reason = None;
        record.startup_deadline = None;
        record.next_retry_at = None;
        record.readiness.reset();
        record.functional_status = None;
        record.runtime_observation = Some(RuntimeObservationRecord {
            observation: RuntimeObservation::Stopped { exit_code: Some(0) },
            observed_at: now,
        });
        let transition = record.transition_from(
            prev,
            exited_handle,
            op_id,
            "process exited cleanly with code 0 after reaching ready",
            Some(0),
        );
        self.finish_service_transition(record, transition);
        true
    }

    /// Record a clean `exit_code == Some(0)` completion after the service reached [`ServiceState::Ready`].
    pub fn record_clean_exit(&self, id: &str, now: Instant) -> bool {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return false;
        };
        self.record_clean_exit_for_generation(id, generation, now)
    }

    /// Record a clean service shutdown for a specific `launch_generation`.
    ///
    /// Rejects stale stops if `generation != record.launch_generation`.
    pub fn record_stop_for_generation(&self, id: &str, generation: u64) -> bool {
        let Some(mut record) = self.services.get_mut(id) else {
            return false;
        };
        if record.launch_generation != generation {
            return false;
        }
        let prev = record.state;
        let stopped_handle = record.current_handle.clone();
        let op_id = record.active_operation_id.take();
        record.archive_current_handle();
        record.state = ServiceState::Stopped;
        record.completed_cleanly = false;
        record.startup_deadline = None;
        record.next_retry_at = None;
        record.readiness.reset();
        record.functional_status = None;
        let transition = record.transition_from(
            prev,
            stopped_handle,
            op_id,
            "service stopped cleanly",
            record.last_exit_code,
        );
        self.finish_service_transition(record, transition);
        true
    }

    /// Record a clean service shutdown.
    pub fn record_stop(&self, id: &str) {
        let Some(generation) = self.services.get(id).map(|r| r.launch_generation) else {
            return;
        };
        let _ = self.record_stop_for_generation(id, generation);
    }

    /// Get active handle for a service.
    #[must_use]
    pub fn active_handle(&self, id: &str) -> Option<String> {
        self.services.get(id).and_then(|r| r.current_handle.clone())
    }

    /// Get full handle history (previous and current) for a service.
    #[must_use]
    pub fn handle_history(&self, id: &str) -> Vec<String> {
        if let Some(record) = self.services.get(id) {
            let mut all = record.previous_handles.clone();
            if let Some(ref cur) = record.current_handle {
                all.push(cur.clone());
            }
            all
        } else {
            Vec::new()
        }
    }

    /// Increment both the episode and total restart counters for a service, returning the current
    /// recovery episode restart count (`episode_restart_count`).
    pub fn increment_restarts(&self, id: &str) -> u32 {
        if let Some(mut record) = self.services.get_mut(id) {
            record.episode_restart_count += 1;
            record.total_restart_count += 1;
            record.episode_restart_count
        } else {
            0
        }
    }

    /// Get a snapshot of a service record by ID.
    #[must_use]
    pub fn get_service(&self, id: &str) -> Option<ServiceRecord> {
        self.services.get(id).map(|r| r.value().clone())
    }

    /// Return a snapshot of all registered service records.
    #[must_use]
    pub fn all_services(&self) -> Vec<ServiceRecord> {
        self.services.iter().map(|r| r.value().clone()).collect()
    }

    /// Return a snapshot of desired-running services in active supervision states
    /// (`Starting`, `Running`, `Ready`, `Degraded`, `Unknown`).
    #[must_use]
    pub fn active_services(&self) -> Vec<ServiceRecord> {
        self.services
            .iter()
            .filter(|entry| {
                let r = entry.value();
                r.desired_state == DesiredState::Running
                    && matches!(
                        r.state,
                        ServiceState::Starting
                            | ServiceState::Running
                            | ServiceState::Ready
                            | ServiceState::Degraded
                            | ServiceState::Unknown
                    )
            })
            .map(|entry| entry.value().clone())
            .collect()
    }

    /// Return the identifiers of all registered services without cloning [`ServiceRecord`] payloads.
    #[must_use]
    pub fn service_ids(&self) -> Vec<String> {
        self.services.iter().map(|r| r.key().clone()).collect()
    }

    /// Map a projection function over all registered [`ServiceRecord`] entries in place without cloning records.
    pub fn map_services<T, F>(&self, mut f: F) -> Vec<T>
    where
        F: FnMut(&ServiceRecord) -> T,
    {
        self.services.iter().map(|entry| f(entry.value())).collect()
    }

    /// Evaluate aggregated system health across registered services without cloning [`ServiceRecord`]s.
    ///
    /// Combines authoritative lifecycle state (`ServiceRecord::state`) with fresh, read-only external
    /// functional status (`ServiceRecord::functional_status`) for active (`Running` or `Ready`)
    /// services without mutating lifecycle state or triggering restarts. External functional status
    /// older than [`DEFAULT_FUNCTIONAL_STATUS_TTL_SECS`] ages out of aggregation cleanly.
    #[must_use]
    pub fn evaluate_system_health(&self) -> crate::health::models::SystemHealthState {
        self.evaluate_system_health_at(
            Instant::now(),
            Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS),
        )
    }

    /// Evaluate aggregated system health at `now` using [`ServiceRecord::effective_functional_status`]
    /// for active (`Running` or `Ready`) services without mutating lifecycle state or triggering restarts.
    #[must_use]
    pub fn evaluate_system_health_at(
        &self,
        now: Instant,
        max_functional_age: Duration,
    ) -> crate::health::models::SystemHealthState {
        use crate::health::models::SystemHealthState;

        if self.services.is_empty() {
            return SystemHealthState::Healthy;
        }

        let mut has_degraded = false;
        for entry in &self.services {
            let record = entry.value();
            match record.state {
                ServiceState::Failed => return SystemHealthState::Faulted,
                ServiceState::Degraded | ServiceState::Unknown => has_degraded = true,
                _ if !record.is_desired_state_satisfied() => has_degraded = true,
                _ => {}
            }

            if matches!(record.state, ServiceState::Running | ServiceState::Ready) {
                match record.effective_functional_status(now, max_functional_age) {
                    FunctionalStatusState::Failed => return SystemHealthState::Faulted,
                    FunctionalStatusState::Degraded | FunctionalStatusState::Stale => {
                        has_degraded = true;
                    }
                    FunctionalStatusState::Nominal | FunctionalStatusState::Unobserved => {}
                }
            }
        }

        if has_degraded {
            SystemHealthState::Degraded
        } else {
            SystemHealthState::Healthy
        }
    }

    /// Return the total number of registered services.
    #[must_use]
    pub fn service_count(&self) -> usize {
        self.services.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{HealthCheckConfig, LifecycleConfig, RuntimeType, ServiceDefinition};

    #[test]
    fn registers_and_updates_bookkeeping() {
        let registry = ServiceRegistry::new();
        let def = ServiceDefinition {
            id: "test-service".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        };

        registry.register(def);
        assert_eq!(registry.service_count(), 1);
        let initial = registry.get_service("test-service").unwrap();
        assert_eq!(initial.desired_state, DesiredState::Running);
        assert_eq!(initial.state, ServiceState::Registered);
        assert_eq!(initial.readiness.basis, ReadinessBasis::RuntimeOnly);
        assert!(!initial.readiness.ready);
        assert!(initial.functional_status.is_none());

        registry.record_start("test-service", "handle-1");
        assert_eq!(
            registry.active_handle("test-service"),
            Some("handle-1".to_string())
        );
        let started = registry.get_service("test-service").unwrap();
        assert_eq!(started.state, ServiceState::Ready);
        assert!(started.readiness.ready);
        assert_eq!(started.launch_generation, 1);

        registry.record_start("test-service", "handle-2");
        assert_eq!(
            registry.active_handle("test-service"),
            Some("handle-2".to_string())
        );
        assert_eq!(
            registry.handle_history("test-service"),
            vec!["handle-1".to_string(), "handle-2".to_string()]
        );
    }

    #[test]
    fn caps_history_and_truncates_reasons() {
        let registry = ServiceRegistry::new();
        let def = ServiceDefinition {
            id: "cap-test".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        };
        registry.register(def);

        for i in 0..25 {
            registry.record_start("cap-test", &format!("h-{i}"));
        }

        let record = registry.get_service("cap-test").unwrap();
        assert_eq!(record.previous_handles.len(), MAX_HANDLE_HISTORY);
        assert_eq!(record.current_handle, Some("h-24".to_string()));

        let long_reason = "x".repeat(2000);
        registry.record_stop_failure("cap-test", Some(long_reason.clone()));
        let stop_failed = registry.get_service("cap-test").unwrap();
        assert_eq!(stop_failed.state, ServiceState::Failed);
        assert_eq!(stop_failed.current_handle, Some("h-24".to_string()));
        assert!(
            stop_failed
                .failure_reason
                .unwrap()
                .ends_with("... (truncated)")
        );

        registry.record_failure("cap-test", Some(1), Some(long_reason));
        let failed = registry.get_service("cap-test").unwrap();
        assert!(failed.failure_reason.unwrap().ends_with("... (truncated)"));
        assert!(failed.current_handle.is_none());

        let multibyte_reason = format!("{}{}", "x".repeat(1023), "—".repeat(400));
        registry.record_failure("cap-test", Some(1), Some(multibyte_reason));
        let multibyte_failed = registry.get_service("cap-test").unwrap();
        assert!(
            multibyte_failed
                .failure_reason
                .unwrap()
                .ends_with("... (truncated)")
        );
    }

    #[test]
    fn handles_queries_for_unregistered_services() {
        let registry = ServiceRegistry::new();
        assert!(registry.get_service("nonexistent").is_none());
        assert!(registry.active_handle("nonexistent").is_none());
        assert!(registry.handle_history("nonexistent").is_empty());
        assert_eq!(registry.increment_restarts("nonexistent"), 0);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Uninitialized
        );
    }

    #[test]
    fn tracks_and_evaluates_controller_state() {
        let registry = ServiceRegistry::new();

        // Preserve explicit initialization and fault phases when no services are registered yet
        registry.set_controller_state(ControllerState::LoadingConfig);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::LoadingConfig
        );
        registry.set_controller_state(ControllerState::DiscoveringServices);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::DiscoveringServices
        );
        registry.set_controller_state(ControllerState::PlanningDeployment);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::PlanningDeployment
        );
        registry.set_controller_state(ControllerState::Faulted);
        assert_eq!(registry.update_controller_state(), ControllerState::Faulted);
        assert!(!registry.is_shutting_down());

        let def = ServiceDefinition {
            id: "svc1".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        };

        registry.register(def);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Reconciling
        );

        registry.record_start("svc1", "h1");
        assert_eq!(registry.update_controller_state(), ControllerState::Running);

        registry.update_state("svc1", ServiceState::Unknown);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Degraded
        );

        registry.update_state("svc1", ServiceState::Degraded);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Degraded
        );

        registry.record_failure("svc1", Some(1), Some("crash".to_string()));
        assert_eq!(registry.update_controller_state(), ControllerState::Faulted);

        // Explicit Draining, Faulted-after-Draining, and Stopped phases must not be overwritten by update_controller_state
        registry.set_controller_state(ControllerState::Draining);
        assert!(registry.is_shutting_down());
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Draining
        );
        registry.record_start("svc1", "h2");
        registry.set_controller_state(ControllerState::Faulted);
        assert!(registry.is_shutting_down());
        assert_eq!(registry.update_controller_state(), ControllerState::Faulted);
        registry.set_controller_state(ControllerState::Stopped);
        assert!(registry.is_shutting_down());
        assert_eq!(registry.update_controller_state(), ControllerState::Stopped);
    }

    #[test]
    fn rejects_stale_generation_completions_and_desired_stopped_launches() {
        let registry = ServiceRegistry::new();
        let def = ServiceDefinition {
            id: "gen-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        };
        registry.register(def);

        let now = Instant::now();
        let (gen1, _op1) = registry.begin_launch("gen-svc", now).unwrap();
        let (gen2, _op2) = registry.begin_launch("gen-svc", now).unwrap();
        assert_eq!(gen1, 1);
        assert_eq!(gen2, 2);

        // Stale completion from gen1 must be rejected
        assert!(!registry.record_start_for_generation("gen-svc", gen1, "stale-handle", now));
        assert!(registry.active_handle("gen-svc").is_none());

        // Current generation gen2 succeeds; because health_check is configured, state is Running (not yet Ready)
        assert!(registry.record_start_for_generation("gen-svc", gen2, "live-handle", now));
        let rec = registry.get_service("gen-svc").unwrap();
        assert_eq!(rec.state, ServiceState::Running);
        assert!(!rec.readiness.ready);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Reconciling
        );

        // Stale observation, failure, stop, and probe completions from gen1 are rejected
        assert!(!registry.record_observation_for_generation(
            "gen-svc",
            gen1,
            RuntimeObservation::Stopped { exit_code: Some(1) },
            now
        ));
        assert!(!registry.record_failure_for_generation(
            "gen-svc",
            gen1,
            Some(1),
            Some("stale failure".to_string())
        ));
        assert!(!registry.record_stop_for_generation("gen-svc", gen1));
        assert!(!registry.record_ready_for_generation("gen-svc", gen1, now));
        assert!(
            registry
                .record_probe_failure_for_generation("gen-svc", gen1, now)
                .is_none()
        );
        assert_eq!(
            registry.active_handle("gen-svc"),
            Some("live-handle".to_string())
        );

        // Transitioning desired_state to Stopped blocks further launches and stale starts
        assert!(registry.set_desired_state("gen-svc", DesiredState::Stopped));
        assert!(registry.begin_launch("gen-svc", now).is_none());
        assert!(!registry.record_start_for_generation("gen-svc", gen2, "late-handle", now));
    }

    #[test]
    fn tracks_episode_and_total_restarts_and_resets_episode_after_60s_ready() {
        let registry = ServiceRegistry::new();
        let def = ServiceDefinition {
            id: "retry-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        };
        registry.register(def);

        let t0 = Instant::now();
        assert_eq!(registry.increment_restarts("retry-svc"), 1);
        assert_eq!(registry.increment_restarts("retry-svc"), 2);

        let rec = registry.get_service("retry-svc").unwrap();
        assert_eq!(rec.episode_restart_count, 2);
        assert_eq!(rec.total_restart_count, 2);

        let (generation, _) = registry.begin_launch("retry-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("retry-svc", generation, "h-1", t0));

        // Before 60s in Ready, episode_restart_count does not reset
        assert!(!registry.maybe_reset_episode_restarts("retry-svc", t0 + Duration::from_secs(59)));
        assert_eq!(
            registry
                .get_service("retry-svc")
                .unwrap()
                .episode_restart_count,
            2
        );

        // Leaving Ready (e.g. to Unknown) clears the consecutive ready_since streak
        registry.update_state("retry-svc", ServiceState::Unknown);
        assert!(
            registry
                .get_service("retry-svc")
                .unwrap()
                .readiness
                .ready_since
                .is_none()
        );
        let t_reenter = t0 + Duration::from_secs(30);
        assert!(registry.record_ready_for_generation("retry-svc", generation, t_reenter));
        assert!(!registry.maybe_reset_episode_restarts("retry-svc", t0 + Duration::from_secs(60)));

        // At 60s of uninterrupted Ready since t_reenter, episode_restart_count resets to 0 while total_restart_count stays 2
        assert!(
            registry.maybe_reset_episode_restarts("retry-svc", t_reenter + Duration::from_secs(60))
        );
        let after = registry.get_service("retry-svc").unwrap();
        assert_eq!(after.episode_restart_count, 0);
        assert_eq!(after.total_restart_count, 2);

        // Next failure episode starts episode_restart_count at 1 while total_restart_count reaches 3
        assert_eq!(registry.increment_restarts("retry-svc"), 1);
        let next_ep = registry.get_service("retry-svc").unwrap();
        assert_eq!(next_ep.episode_restart_count, 1);
        assert_eq!(next_ep.total_restart_count, 3);
    }

    #[test]
    fn desired_stopped_service_satisfies_controller_state_without_launching() {
        let registry = ServiceRegistry::new();
        let stopped_def = ServiceDefinition {
            id: "stopped-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            lifecycle: LifecycleConfig {
                desired_state: DesiredState::Stopped,
                ..Default::default()
            },
            ..Default::default()
        };
        let running_def = ServiceDefinition {
            id: "running-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        };

        registry.register(stopped_def);
        assert_eq!(
            registry.get_service("stopped-svc").unwrap().state,
            ServiceState::Stopped
        );
        assert_eq!(registry.update_controller_state(), ControllerState::Stopped);

        registry.register(running_def);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Reconciling
        );

        registry.record_start("running-svc", "h-run");
        assert_eq!(registry.update_controller_state(), ControllerState::Running);
    }

    #[test]
    fn distinguishes_clean_post_ready_exit_zero_from_premature_startup_exit() {
        let registry = ServiceRegistry::new();
        let probe_def = ServiceDefinition {
            id: "probe-svc".to_string(),
            runtime: RuntimeType::Http,
            reference: "http://127.0.0.1:8080/health".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        };
        registry.register(probe_def);

        let now = Instant::now();
        let (gen1, _) = registry.begin_launch("probe-svc", now).unwrap();
        assert!(registry.record_start_for_generation("probe-svc", gen1, "h-1", now));

        // Still in Running (has not reached Ready yet); exiting 0 must NOT be accepted as clean exit
        assert!(!registry.record_clean_exit_for_generation("probe-svc", gen1, now));

        // Transition to Ready via passing probe, then degrade via 3 failed probes (which clears ready_since),
        // then exit 0 cleanly under on-failure; reached_ready remains true for this generation.
        assert!(registry.record_ready_for_generation("probe-svc", gen1, now));
        assert_eq!(
            registry.record_probe_failure_for_generation("probe-svc", gen1, now),
            Some(1)
        );
        assert_eq!(
            registry.record_probe_failure_for_generation("probe-svc", gen1, now),
            Some(2)
        );
        assert_eq!(
            registry.record_probe_failure_for_generation("probe-svc", gen1, now),
            Some(3)
        );
        let degraded = registry.get_service("probe-svc").unwrap();
        assert_eq!(degraded.state, ServiceState::Degraded);
        assert!(degraded.readiness.ready_since.is_none());
        assert!(degraded.readiness.reached_ready);

        assert!(registry.record_clean_exit_for_generation("probe-svc", gen1, now));

        let rec = registry.get_service("probe-svc").unwrap();
        assert_eq!(rec.state, ServiceState::Stopped);
        assert_eq!(rec.last_exit_code, Some(0));
        assert!(rec.completed_cleanly);
        assert!(rec.is_desired_state_satisfied());
        assert_eq!(registry.update_controller_state(), ControllerState::Stopped);
    }

    #[test]
    fn rolls_up_publication_degradation_and_computes_observation_staleness() {
        let registry = ServiceRegistry::new();
        let def = ServiceDefinition {
            id: "pub-svc".to_string(),
            runtime: RuntimeType::Http,
            reference: "http://127.0.0.1:8080/health".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        };
        registry.register(def);

        let t0 = Instant::now();
        let (gen1, _) = registry.begin_launch("pub-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("pub-svc", gen1, "h-1", t0));
        assert!(registry.record_ready_for_generation("pub-svc", gen1, t0));
        assert_eq!(registry.update_controller_state(), ControllerState::Running);

        // Degraded outbound publication or inbound subscription rolls ControllerState to Degraded
        registry.set_publication_degraded(true);
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Degraded
        );
        registry.set_publication_degraded(false);
        assert_eq!(registry.update_controller_state(), ControllerState::Running);

        assert!(!registry.is_subscription_degraded());
        registry.set_subscription_degraded(true);
        assert!(registry.is_subscription_degraded());
        assert_eq!(
            registry.update_controller_state(),
            ControllerState::Degraded
        );
        registry.set_subscription_degraded(false);
        assert!(!registry.is_subscription_degraded());
        assert_eq!(registry.update_controller_state(), ControllerState::Running);

        // Check observation_age_ms and 6-second probe staleness threshold
        let rec = registry.get_service("pub-svc").unwrap();
        assert_eq!(
            rec.observation_age_ms(t0 + Duration::from_millis(1500)),
            Some(1500)
        );
        assert!(!rec.is_probe_stale(t0 + Duration::from_secs(6), Duration::from_secs(6)));
        assert!(rec.is_probe_stale(t0 + Duration::from_millis(6001), Duration::from_secs(6)));
    }

    #[test]
    fn degrades_and_restores_dependent_service_without_losing_own_readiness() {
        let registry = ServiceRegistry::new();
        let dep_def = ServiceDefinition {
            id: "sleet".to_string(),
            runtime: RuntimeType::Binary,
            reference: "sleet".to_string(),
            ..Default::default()
        };
        let app_def = ServiceDefinition {
            id: "squall".to_string(),
            runtime: RuntimeType::Binary,
            reference: "squall".to_string(),
            dependencies: vec!["sleet".to_string()],
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        };

        registry.register(dep_def);
        registry.register(app_def);
        assert!(!registry.are_dependencies_ready("squall"));

        let now = Instant::now();
        let (dep_gen, _) = registry.begin_launch("sleet", now).unwrap();
        assert!(registry.record_start_for_generation("sleet", dep_gen, "h-sleet", now));
        assert!(registry.are_dependencies_ready("squall"));

        let (app_gen, _) = registry.begin_launch("squall", now).unwrap();
        assert!(registry.record_start_for_generation("squall", app_gen, "h-squall", now));
        assert!(registry.record_ready_for_generation("squall", app_gen, now));
        assert_eq!(
            registry.get_service("squall").unwrap().state,
            ServiceState::Ready
        );

        // Dependency fails -> sync_dependency_degradation transitions squall to Degraded while preserving own readiness
        registry.record_failure_for_generation(
            "sleet",
            dep_gen,
            Some(1),
            Some("crashed".to_string()),
        );
        assert!(!registry.are_dependencies_ready("squall"));
        assert!(registry.sync_dependency_degradation("squall", now));

        let degraded_app = registry.get_service("squall").unwrap();
        assert_eq!(degraded_app.state, ServiceState::Degraded);
        assert!(degraded_app.readiness.ready);
        assert!(degraded_app.readiness.reached_ready);
        assert!(degraded_app.readiness.ready_since.is_none());

        // Passing HTTP probe on squall while sleet is still Failed keeps squall in Degraded
        let t_probe = now + Duration::from_secs(2);
        assert!(registry.record_ready_for_generation("squall", app_gen, t_probe));
        assert_eq!(
            registry.get_service("squall").unwrap().state,
            ServiceState::Degraded
        );

        // Once sleet recovers to Ready, sync_dependency_degradation restores squall to Ready
        let (dep_gen2, _) = registry.begin_launch("sleet", t_probe).unwrap();
        assert!(registry.record_start_for_generation("sleet", dep_gen2, "h-sleet-2", t_probe));
        assert!(registry.sync_dependency_degradation("squall", t_probe));
        assert_eq!(
            registry.get_service("squall").unwrap().state,
            ServiceState::Ready
        );
    }

    #[test]
    fn transitions_into_and_out_of_unknown_on_runtime_observations() {
        let registry = ServiceRegistry::new();
        registry.register(ServiceDefinition {
            id: "rt-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "rt".to_string(),
            ..Default::default()
        });
        registry.register(ServiceDefinition {
            id: "http-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "http".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        });

        let t0 = Instant::now();
        let (rt_gen, _) = registry.begin_launch("rt-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("rt-svc", rt_gen, "h-rt", t0));

        // RuntimeOnly: Ready -> Unknown (preserving handle) -> Ready on fresh Running observation
        let t1 = t0 + Duration::from_secs(2);
        assert!(registry.record_observation("rt-svc", RuntimeObservation::Unknown, t1));
        let rt_unk = registry.get_service("rt-svc").unwrap();
        assert_eq!(rt_unk.state, ServiceState::Unknown);
        assert_eq!(rt_unk.current_handle.as_deref(), Some("h-rt"));
        assert!(rt_unk.readiness.ready_since.is_none());

        let t2 = t0 + Duration::from_secs(4);
        let running_rt = RuntimeObservation::Running {
            handle: "h-rt".to_string(),
        };
        assert!(registry.record_observation("rt-svc", running_rt, t2));
        assert_eq!(
            registry.get_service("rt-svc").unwrap().state,
            ServiceState::Ready
        );

        // HttpProbe before reaching Ready: Running -> Unknown -> Running
        let (http_gen, _) = registry.begin_launch("http-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("http-svc", http_gen, "h-http", t0));
        let running_http = RuntimeObservation::Running {
            handle: "h-http".to_string(),
        };
        assert!(registry.record_observation("http-svc", RuntimeObservation::Unknown, t1));
        assert_eq!(
            registry.get_service("http-svc").unwrap().state,
            ServiceState::Unknown
        );
        assert!(registry.record_observation("http-svc", running_http.clone(), t2));
        assert_eq!(
            registry.get_service("http-svc").unwrap().state,
            ServiceState::Running
        );

        // HttpProbe after reaching Ready: Ready -> Unknown -> Ready (fresh) vs Degraded (stale > 6s)
        assert!(registry.record_ready_for_generation("http-svc", http_gen, t2));
        assert!(registry.record_observation(
            "http-svc",
            RuntimeObservation::Unknown,
            t2 + Duration::from_secs(1)
        ));
        assert!(registry.record_observation(
            "http-svc",
            running_http.clone(),
            t2 + Duration::from_secs(2)
        ));
        assert_eq!(
            registry.get_service("http-svc").unwrap().state,
            ServiceState::Ready
        );

        assert!(registry.record_observation(
            "http-svc",
            RuntimeObservation::Unknown,
            t2 + Duration::from_secs(3)
        ));
        assert!(registry.record_observation("http-svc", running_http, t2 + Duration::from_secs(7)));
        assert_eq!(
            registry.get_service("http-svc").unwrap().state,
            ServiceState::Degraded
        );
    }

    #[test]
    fn schedules_non_blocking_retries_and_evaluates_readiness_state_staleness() {
        let registry = ServiceRegistry::new();
        registry.register(ServiceDefinition {
            id: "retry-policy-svc".to_string(),
            runtime: RuntimeType::Http,
            reference: "http://127.0.0.1:8080/health".to_string(),
            health_check: HealthCheckConfig {
                host: None,
                port: Some(8080),
                path: Some("/health".to_string()),
            },
            ..Default::default()
        });

        let t0 = Instant::now();
        assert!(registry.can_launch("retry-policy-svc", t0));
        let (gen1, _) = registry.begin_launch("retry-policy-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("retry-policy-svc", gen1, "h-1", t0));
        assert_eq!(
            registry
                .get_service("retry-policy-svc")
                .unwrap()
                .readiness_state(t0, Duration::from_secs(6)),
            ReadinessState::NotReady
        );

        assert!(registry.record_ready_for_generation("retry-policy-svc", gen1, t0));
        assert_eq!(
            registry
                .get_service("retry-policy-svc")
                .unwrap()
                .readiness_state(t0 + Duration::from_secs(6), Duration::from_secs(6)),
            ReadinessState::Ready
        );

        // Stale probe (> 6s) marks readiness Stale and degrades the service
        let t_stale = t0 + Duration::from_millis(6001);
        assert_eq!(
            registry
                .get_service("retry-policy-svc")
                .unwrap()
                .readiness_state(t_stale, Duration::from_secs(6)),
            ReadinessState::Stale
        );
        assert!(registry.mark_probe_stale_for_generation(
            "retry-policy-svc",
            gen1,
            t_stale,
            Duration::from_secs(6)
        ));
        assert_eq!(
            registry.get_service("retry-policy-svc").unwrap().state,
            ServiceState::Degraded
        );

        // Clean post-Ready exit 0 under OnFailure does NOT schedule a retry
        assert!(registry.record_clean_exit_for_generation("retry-policy-svc", gen1, t_stale));
        assert!(
            registry
                .schedule_retry_for_generation("retry-policy-svc", gen1, 5, t_stale)
                .is_none()
        );

        // Non-zero crash schedules 5 attempts with [2, 4, 8, 16, 30]s backoff in Pending
        registry.record_failure_for_generation(
            "retry-policy-svc",
            gen1,
            Some(1),
            Some("crash".to_string()),
        );
        for (expected_attempt, expected_secs) in [(1, 2), (2, 4), (3, 8), (4, 16), (5, 30)] {
            let (attempt, backoff) = registry
                .schedule_retry_for_generation("retry-policy-svc", gen1, 5, t_stale)
                .unwrap();
            assert_eq!(attempt, expected_attempt);
            assert_eq!(backoff, Duration::from_secs(expected_secs));
            assert_eq!(
                registry.get_service("retry-policy-svc").unwrap().state,
                ServiceState::Pending
            );
            assert!(!registry.can_launch("retry-policy-svc", t_stale + Duration::from_secs(1)));
            assert!(registry.can_launch("retry-policy-svc", t_stale + backoff));
        }

        // 6th attempt exhausts the 5-retry budget and transitions to Failed
        assert!(
            registry
                .schedule_retry_for_generation("retry-policy-svc", gen1, 5, t_stale)
                .is_none()
        );
        let exhausted = registry.get_service("retry-policy-svc").unwrap();
        assert_eq!(exhausted.state, ServiceState::Failed);
        assert!(
            exhausted
                .failure_reason
                .unwrap_or_default()
                .contains("Exceeded maximum restart attempt cap (5)")
        );
    }

    #[test]
    fn emits_and_caps_structured_lifecycle_events_with_operation_correlation() {
        let registry = ServiceRegistry::with_run_id("sc-test-run-01");
        assert_eq!(registry.run_id(), "sc-test-run-01");

        registry.set_controller_state(ControllerState::LoadingConfig);
        registry.register(ServiceDefinition {
            id: "evt-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "bin/evt".to_string(),
            ..Default::default()
        });

        let now = Instant::now();
        let (gen1, op1) = registry.begin_launch("evt-svc", now).unwrap();
        assert!(registry.record_start_for_generation("evt-svc", gen1, "pid-100", now));
        registry.update_controller_state();

        let events = registry.lifecycle_events();
        assert_eq!(events.len(), 5);
        assert_eq!(
            events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        assert!(
            events
                .iter()
                .all(|e| e.run_id == "sc-test-run-01" && e.timestamp_utc.ends_with('Z'))
        );
        assert_eq!(events[2].previous_state, "registered");
        assert_eq!(events[2].new_state, "starting");
        assert_eq!(events[2].operation_id, Some(op1));
        assert_eq!(events[3].previous_state, "starting");
        assert_eq!(events[3].new_state, "ready");
        assert_eq!(events[3].handle.as_deref(), Some("pid-100"));
        assert_eq!(events[3].operation_id, Some(op1));
        assert_eq!(events[3].outcome, "ready");
        assert_eq!(events[4].scope, LifecycleEventScope::Controller);
        assert_eq!(events[4].previous_state, "loading-config");
        assert_eq!(events[4].new_state, "running");

        for i in 0..(MAX_LIFECYCLE_EVENTS + 10) {
            let state = if i % 2 == 0 {
                ServiceState::Degraded
            } else {
                ServiceState::Ready
            };
            registry.update_state("evt-svc", state);
        }
        let capped = registry.lifecycle_events();
        assert_eq!(capped.len(), MAX_LIFECYCLE_EVENTS);
    }

    #[test]
    fn container_runtime_only_waits_for_running_observation_before_ready() {
        let registry = ServiceRegistry::new();
        registry.register(ServiceDefinition {
            id: "jsbsim".to_string(),
            runtime: RuntimeType::Container,
            reference: "example/jsbsim:v1".to_string(),
            ..Default::default()
        });

        let t0 = Instant::now();
        let (gen1, _) = registry.begin_launch("jsbsim", t0).unwrap();
        assert!(registry.record_start_for_generation("jsbsim", gen1, "cid-1", t0));

        // Must stay Running (not flash Ready) with startup_deadline preserved until observed healthy
        let rec = registry.get_service("jsbsim").unwrap();
        assert_eq!(rec.state, ServiceState::Running);
        assert!(!rec.readiness.ready);
        assert!(!rec.readiness.reached_ready);
        assert!(rec.startup_deadline.is_some());

        // Starting observation keeps it Running without setting reached_ready
        assert!(registry.record_observation_for_generation(
            "jsbsim",
            gen1,
            RuntimeObservation::Starting {
                handle: "cid-1".to_string(),
            },
            t0 + Duration::from_secs(1),
        ));
        let rec = registry.get_service("jsbsim").unwrap();
        assert_eq!(rec.state, ServiceState::Running);
        assert!(!rec.readiness.ready);
        assert!(!rec.readiness.reached_ready);

        // Running (healthy / no healthcheck) transitions cleanly to Ready
        assert!(registry.record_observation_for_generation(
            "jsbsim",
            gen1,
            RuntimeObservation::Running {
                handle: "cid-1".to_string(),
            },
            t0 + Duration::from_secs(2),
        ));
        let rec = registry.get_service("jsbsim").unwrap();
        assert_eq!(rec.state, ServiceState::Ready);
        assert!(rec.readiness.ready);
        assert!(rec.readiness.reached_ready);
        assert!(rec.startup_deadline.is_none());
    }

    fn oms_service_def(id: &str, oms_id: &str, msg_type: &str) -> ServiceDefinition {
        use crate::config::{InterfacesConfig, OmsInterfaceConfig};
        ServiceDefinition {
            id: id.to_string(),
            runtime: RuntimeType::Binary,
            reference: "/bin/true".to_string(),
            interfaces: Some(InterfacesConfig {
                oms: Some(OmsInterfaceConfig {
                    protocol: Some("owp".to_string()),
                    service_id: Some(oms_id.to_string()),
                    publish: vec![msg_type.to_string()],
                    subscribe: Vec::new(),
                }),
                mel: None,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn evaluates_functional_status_rollup_without_mutating_lifecycle_state() {
        use crate::health::models::SystemHealthState;

        let registry = ServiceRegistry::new();
        registry.register(oms_service_def(
            "rf-fm-demod-skill",
            "rf-fm-demod",
            "ServiceStatus",
        ));
        registry.register(ServiceDefinition {
            id: "runtime-only-svc".to_string(),
            runtime: RuntimeType::Binary,
            reference: "/bin/true".to_string(),
            ..Default::default()
        });

        assert_eq!(
            registry.resolve_service_id_by_oms_id("rf-fm-demod"),
            Some("rf-fm-demod-skill".to_string())
        );
        // Runtime-only service without OMS opt-in is never matched
        assert_eq!(
            registry.resolve_service_id_by_oms_id("runtime-only-svc"),
            None
        );
        assert_eq!(registry.resolve_service_id_by_oms_id("RF-FM-DEMOD"), None);
        assert_eq!(registry.resolve_service_id_by_oms_id("unknown"), None);

        registry.record_start("rf-fm-demod-skill", "pid-1");
        registry.record_start("runtime-only-svc", "pid-2");
        assert_eq!(
            registry.evaluate_system_health(),
            SystemHealthState::Healthy
        );

        let now = Instant::now();
        // Degraded functional status rolls up to Degraded without mutating ServiceState::Ready
        assert!(registry.record_functional_status(
            "rf-fm-demod-skill",
            FunctionalStatusState::Degraded,
            "DEGRADED",
            Some("high noise floor".to_string()),
            now,
        ));
        assert_eq!(
            registry.evaluate_system_health(),
            SystemHealthState::Degraded
        );
        assert_eq!(
            registry.get_service("rf-fm-demod-skill").unwrap().state,
            ServiceState::Ready
        );

        // Failed functional status rolls up to Faulted without mutating ServiceState::Ready
        assert!(registry.record_functional_status(
            "rf-fm-demod-skill",
            FunctionalStatusState::Failed,
            "INOPERABLE",
            Some("SDR locked up".to_string()),
            now,
        ));
        assert_eq!(
            registry.evaluate_system_health(),
            SystemHealthState::Faulted
        );
        let rec = registry.get_service("rf-fm-demod-skill").unwrap();
        assert_eq!(rec.state, ServiceState::Ready);
        assert_eq!(rec.current_handle.as_deref(), Some("pid-1"));

        // Recovery back to Nominal restores Healthy
        assert!(registry.record_functional_status(
            "rf-fm-demod-skill",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            now,
        ));
        assert_eq!(
            registry.evaluate_system_health(),
            SystemHealthState::Healthy
        );
    }

    #[tokio::test]
    async fn record_functional_status_notifies_waiters_only_on_state_change() {
        let registry = ServiceRegistry::new();
        registry.register(oms_service_def("svc-a", "svc-a", "ServiceStatus"));
        let now = Instant::now();

        // First status (None -> Nominal) notifies
        let first_wait = registry.state_notify().notified();
        tokio::pin!(first_wait);
        first_wait.as_mut().enable();
        assert!(registry.record_functional_status(
            "svc-a",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            now,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), first_wait)
                .await
                .is_ok()
        );

        // Repeated same fresh state (Nominal -> Nominal) does NOT notify
        let same_wait = registry.state_notify().notified();
        tokio::pin!(same_wait);
        same_wait.as_mut().enable();
        assert!(registry.record_functional_status(
            "svc-a",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            now,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), same_wait)
                .await
                .is_err()
        );

        // Stale Nominal -> fresh Nominal DOES notify so recovery publishes immediately
        let recover_wait = registry.state_notify().notified();
        tokio::pin!(recover_wait);
        recover_wait.as_mut().enable();
        assert!(registry.record_functional_status(
            "svc-a",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            now + Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS + 1),
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), recover_wait)
                .await
                .is_ok()
        );
    }

    #[test]
    fn functional_status_clears_across_restart_stop_and_generation_change() {
        use crate::health::models::SystemHealthState;

        let registry = ServiceRegistry::new();
        registry.register(oms_service_def("worker-a", "worker-a", "ServiceStatus"));

        let t0 = Instant::now();
        let (gen1, _) = registry.begin_launch("worker-a", t0).unwrap();
        assert!(registry.record_start_for_generation("worker-a", gen1, "pid-1", t0));
        assert!(registry.record_functional_status(
            "worker-a",
            FunctionalStatusState::Failed,
            "INOPERABLE",
            Some("gen1 fault".to_string()),
            t0,
        ));
        assert_eq!(
            registry.evaluate_system_health_at(t0, Duration::from_secs(60)),
            SystemHealthState::Faulted
        );

        // Generation 2 launch via begin_launch clears gen1's Failed functional_status.
        let t1 = t0 + Duration::from_secs(5);
        let (gen2, _) = registry.begin_launch("worker-a", t1).unwrap();
        assert_eq!(gen2, 2);
        assert!(
            registry
                .get_service("worker-a")
                .unwrap()
                .functional_status
                .is_none()
        );
        assert!(registry.record_start_for_generation("worker-a", gen2, "pid-2", t1));
        assert_eq!(
            registry.evaluate_system_health_at(t1, Duration::from_secs(60)),
            SystemHealthState::Healthy
        );

        // Direct record_start replacement also clears prior generation's functional_status.
        assert!(registry.record_functional_status(
            "worker-a",
            FunctionalStatusState::Degraded,
            "DEGRADED",
            None,
            t1,
        ));
        registry.record_start("worker-a", "pid-3");
        let rec3 = registry.get_service("worker-a").unwrap();
        assert_eq!(rec3.launch_generation, 3);
        assert!(rec3.functional_status.is_none());

        // record_stop clears functional_status.
        assert!(registry.record_functional_status(
            "worker-a",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            t1,
        ));
        registry.record_stop("worker-a");
        assert!(
            registry
                .get_service("worker-a")
                .unwrap()
                .functional_status
                .is_none()
        );

        // record_failure clears functional_status.
        let (gen4, _) = registry.begin_launch("worker-a", t1).unwrap();
        assert!(registry.record_start_for_generation("worker-a", gen4, "pid-4", t1));
        assert!(registry.record_functional_status(
            "worker-a",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            t1,
        ));
        assert!(registry.record_failure_for_generation(
            "worker-a",
            gen4,
            Some(1),
            Some("crashed".to_string()),
        ));
        assert!(
            registry
                .get_service("worker-a")
                .unwrap()
                .functional_status
                .is_none()
        );
    }

    #[test]
    fn effective_functional_status_handles_opt_in_staleness_and_sticky_faults() {
        use crate::health::models::SystemHealthState;

        let registry = ServiceRegistry::new();
        registry.register(oms_service_def("oms-svc", "oms-svc", "ServiceStatus"));
        registry.register(ServiceDefinition {
            id: "rt-only".to_string(),
            runtime: RuntimeType::Binary,
            reference: "/bin/true".to_string(),
            ..Default::default()
        });

        let t0 = Instant::now();
        let ttl = Duration::from_secs(60);
        let eff = |id: &str, at: Instant| {
            registry
                .get_service(id)
                .unwrap()
                .effective_functional_status(at, ttl)
        };
        let (g1, _) = registry.begin_launch("oms-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("oms-svc", g1, "pid-1", t0));
        let (g2, _) = registry.begin_launch("rt-only", t0).unwrap();
        assert!(registry.record_start_for_generation("rt-only", g2, "pid-2", t0));

        // Never-reported Ready service: Unobserved within TTL, Stale once ready_since > TTL
        assert_eq!(eff("oms-svc", t0 + ttl), FunctionalStatusState::Unobserved);
        assert_eq!(
            registry.evaluate_system_health_at(t0 + ttl, ttl),
            SystemHealthState::Healthy
        );
        assert_eq!(
            eff("oms-svc", t0 + Duration::from_secs(61)),
            FunctionalStatusState::Stale
        );
        assert_eq!(
            registry.evaluate_system_health_at(t0 + Duration::from_secs(61), ttl),
            SystemHealthState::Degraded
        );
        assert_eq!(
            eff("rt-only", t0 + Duration::from_secs(120)),
            FunctionalStatusState::Unobserved
        );

        // Fresh Nominal -> Stale past TTL; sticky Degraded & sticky Failed stay past TTL
        let t1 = t0 + Duration::from_secs(70);
        assert!(registry.record_functional_status(
            "oms-svc",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            t1,
        ));
        assert_eq!(
            eff("oms-svc", t1 + Duration::from_secs(30)),
            FunctionalStatusState::Nominal
        );
        assert_eq!(
            eff("oms-svc", t1 + Duration::from_secs(61)),
            FunctionalStatusState::Stale
        );

        let t2 = t1 + Duration::from_secs(70);
        assert!(registry.record_functional_status(
            "oms-svc",
            FunctionalStatusState::Degraded,
            "DEGRADED",
            None,
            t2,
        ));
        assert_eq!(
            eff("oms-svc", t2 + Duration::from_secs(120)),
            FunctionalStatusState::Degraded
        );
        assert_eq!(
            registry.evaluate_system_health_at(t2 + Duration::from_secs(120), ttl),
            SystemHealthState::Degraded
        );

        let t3 = t2 + Duration::from_secs(130);
        assert!(registry.record_functional_status(
            "oms-svc",
            FunctionalStatusState::Failed,
            "INOPERABLE",
            Some("sensor fault".to_string()),
            t3,
        ));
        assert_eq!(
            eff("oms-svc", t3 + Duration::from_secs(120)),
            FunctionalStatusState::Failed
        );
        assert_eq!(
            registry.evaluate_system_health_at(t3 + Duration::from_secs(120), ttl),
            SystemHealthState::Faulted
        );
        let rec = registry.get_service("oms-svc").unwrap();
        assert_eq!(rec.state, ServiceState::Ready);
        assert_eq!(rec.total_restart_count, 0);
    }
}
