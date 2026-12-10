# Lifecycle State Machine and Runtime Adapter Reference

`service-controller` maintains two explicit, deterministic state machines in `ServiceRegistry`:

1. **`ControllerState`** — top-level operational phase of the `service-controller` process.
2. **`ServiceState`** — per-service execution lifecycle state across admission, startup, readiness, supervision, recovery, and shutdown.

All state names serialize in canonical `kebab-case` across HTTP JSON responses and structured log events.

---

## 1. Controller State Machine (`ControllerState`)

```text
uninitialized
  -> loading-config
  -> discovering-services
  -> planning-deployment
  -> reconciling <--> running <--> degraded
         |               |            |
         +---------------+------------+--> faulted
                         |
                         v
                     draining --> stopped
```

| State | `/ready` HTTP Code | Description |
|---|:---:|---|
| `uninitialized` | `503` | Process started; configuration and registry are not yet initialized. |
| `loading-config` | `503` | Parsing and validating controller environment variables and CLI arguments. |
| `discovering-services` | `503` | Loading and validating `service.yaml` files from the target path. |
| `planning-deployment` | `503` | Resolving topological dependency order and registering services. |
| `reconciling` | `200` | Actively launching or recovering services toward `desired_state`. |
| `running` | `200` | Every service with `desired_state: running` is satisfied (`ready` or cleanly completed under `on-failure`/`never`), every service with `desired_state: stopped` is `stopped`, and OWP publication/subscription health is nominal. Strictly Layer 1 (unaffected by Layer 2 `functional_status`). |
| `degraded` | `200` | Active management is running, but at least one service is `degraded` or `unknown`, or OWP status publication/subscription health is degraded. |
| `faulted` | `200` | Admission validation failed or at least one service exhausted its automatic recovery retry budget and remains in `failed`. |
| `draining` | `503` | Graceful shutdown initiated (`SIGINT` or `SIGTERM`); stopping active services in reverse dependency order. |
| `stopped` | `503` | All managed services have stopped and the controller is exiting. |

### `/ready` State Gating

`GET /ready` returns `200 OK` only when `ControllerState::is_active_management()` is `true` (`reconciling`, `running`, `degraded`, or `faulted`). During initialization (`uninitialized`, `loading-config`, `discovering-services`, `planning-deployment`) and shutdown (`draining`, `stopped`), `GET /ready` returns `503 Service Unavailable`:

```json
{
  "status": "not_ready",
  "state": "planning-deployment",
  "reason": "controller is in 'planning-deployment' phase"
}
```

---

## 2. Per-Service Lifecycle State Machine (`ServiceState`)

```text
unregistered --> registered --> pending --> starting --> running --> ready
                     |             ^           |            |         |
                     |             |           +------------+---------+--> degraded
                     |             |           |            |         |       |
                     |             |           +------------+---------+-------+--> unknown
                     |             |           |            |         |
                     |             +-----------+------------+---------+--> failed
                     |                                                |
                     +------------------------------------------------+--> stopping --> stopped
```

| State | Description |
|---|---|
| `unregistered` | Initial placeholder prior to registry insertion. |
| `registered` | Admitted into `ServiceRegistry` with `desired_state: running` and awaiting initial reconciliation. |
| `pending` | Queued for launch, waiting for upstream `dependencies` to reach `ready`, or waiting for a non-blocking retry backoff timer (`next_retry_at`). |
| `starting` | `RuntimeAdapter::start` is in flight for the current `launch_generation`. |
| `running` | Runtime handle (`PID`, container ID, unit name, or HTTP target handle) is active; waiting for HTTP readiness confirmation when `readiness_basis: http-probe` is configured. |
| `ready` | Service is running, its own readiness criteria are satisfied, and all declared `dependencies` are `ready`. |
| `degraded` | Service handle is running, but an upstream dependency is no longer `ready`, or an `http-probe` readiness observation failed 3 consecutive times or became stale (`> 6s`). |
| `stopping` | Graceful stop (`RuntimeAdapter::stop_with_timeout`) is in progress. |
| `stopped` | Service is not running (configured with `desired_state: stopped`, stopped on shutdown, or completed cleanly with exit code `0` after reaching `ready` under `restart_policy: on-failure` or `never`). |
| `failed` | Startup failed, `startup_timeout_seconds` expired before reaching `ready`, or the runtime handle exited unexpectedly. |
| `unknown` | `RuntimeAdapter::observe` returned `RuntimeObservation::Unknown` (for example, a transient `podman`/`docker inspect` or `systemctl show` timeout). The reconciler retains the handle and does not trigger a false restart. |

### Dependency Gating and Degradation Rules

- **Startup gating:** A service with upstream `dependencies` remains in `pending` until every dependency is in `ServiceState::Ready`.
- **Dependency-loss degradation:** If an upstream dependency leaves `ready` while a dependent service is `ready`, `ServiceRegistry::sync_dependency_degradation` transitions the dependent service to `degraded` (`prerequisite dependency not ready`) without clearing the dependent service's own readiness record. When all upstream dependencies return to `ready`, the dependent service restores to `ready` (`prerequisite dependencies restored to ready`).
- **Reverse-dependency shutdown:** On `SIGINT` or `SIGTERM`, `Reconciler::shutdown` transitions the controller to `draining`, cancels any `registered` or `pending` launches (`stopped`), and stops active services in reverse topological order.

---

## 3. Separation of Lifecycle, Readiness, and Functional Status

`service-controller` separates Layer 1 runtime supervision from Layer 2 observed application health across three distinct dimensions on every `ServiceRecord`:

| Dimension | Field(s) in `/status` | Values | Purpose |
|---|---|---|---|
| **Lifecycle State (Layer 1)** | `lifecycle_state` | `ServiceState` (`registered` .. `unknown`) | Authoritative execution state controlled by `Reconciler`. Rolls into `controller_state`. |
| **Readiness (Layer 1)** | `readiness_basis`, `readiness_state`, `observation_age_ms` | Basis: `runtime-only`, `http-probe`<br>State: `not-ready`, `ready`, `stale` | Determines whether downstream dependents may launch. `http-probe` readiness becomes `stale` when `observation_age_ms > 6000` (`DEFAULT_MAX_PROBE_AGE_SECS = 6`). |
| **Functional Status (Layer 2)** | `functional_status`, `functional_status_age_ms` | `unobserved`, `nominal`, `degraded`, `failed`, `stale` | Effective OMS/UCI application health evaluated via `ServiceRecord::effective_functional_status` for services opted in via `interfaces.oms.publish` (`ServiceStatus` or `SubsystemStatus`) and ingested through typed UCI handlers (`HealthEngine::ingest_uci_service_status` / `ingest_uci_subsystem_status`). Non-opted-in services always report `unobserved`. Cleared on restart/stop and never mutates `lifecycle_state` or `controller_state`. |

### Staleness, Sticky Faults, and `OperatorNotification` Scope

- **Stale telemetry (`stale`):** For opted-in services in `running` or `ready`, `nominal` telemetry older than `DEFAULT_FUNCTIONAL_STATUS_TTL_SECS` (60s) — or a `ready` service with no initial telemetry after `ready_since > 60s` — evaluates to `stale`, degrading top-level `system_health` and emitting a deduplicated `WARNING` `OperatorNotification` (recovering with `INFORMATIONAL` once fresh `nominal` resumes).
- **Sticky faults:** Stale `degraded` and `failed` observations remain `degraded` and `failed` past the 60s TTL until fresh telemetry arrives or the service restarts/stops.
- **Controller-unique alerts:** `service-controller` emits `OperatorNotification` only for Layer 1 crashes/recoveries and stale OMS status detections/recoveries; it does not re-alert on live `ServiceStatus = INOPERABLE` or `DEGRADED`.

---

## 4. Non-Blocking Recovery Episode Budget

When a service with `desired_state: running` enters `failed` and its `restart_policy` permits recovery (`always` or `on-failure`):

1. **Episode retry cap:** Each recovery episode allows at most `5` automatic restart attempts (`episode_restart_count <= 5`).
2. **Exponential backoff schedule:** `retry_backoff_duration(attempt)` schedules `next_retry_at` on the `ServiceRecord` using:
   - Attempt 1: `2s`
   - Attempt 2: `4s`
   - Attempt 3: `8s`
   - Attempt 4: `16s`
   - Attempt 5: `30s`
3. **Non-blocking scheduling:** Instead of sleeping inside the reconciler loop, the service transitions to `pending` with `next_retry_at = now + backoff`. Other services continue reconciling concurrently on the `2s` tick.
4. **Episode reset after 60s continuous readiness:** Once a recovered service remains continuously in `ready` for `60` seconds (`EPISODE_RESET_READY_SECS`), `episode_restart_count` resets to `0` while `total_restart_count` preserves the cumulative count for the run.
5. **Retry exhaustion:** When `episode_restart_count` reaches `5` and the service fails again, the service remains in `failed` (`restart policy or retry cap exhausted`), and `ControllerState` transitions to `faulted`.

---

## 5. Runtime Adapter Contract and Generation Fencing

Every runtime adapter implements `RuntimeAdapter`:

- `start(id, reference, options) -> Result<String, AdapterError>`: Launches or registers the service and returns its runtime handle.
- `stop(id, handle) -> Result<(), AdapterError>` and `stop_with_timeout(id, handle, shutdown_timeout_seconds) -> Result<(), AdapterError>`: Requests graceful termination (`SIGTERM`, `podman`/`docker stop -t`, or `systemctl stop`) and escalates to `SIGKILL` after `shutdown_timeout_seconds`.
- `remove(id, handle) -> Result<(), AdapterError>`: Cleans up residual container or unit state (`podman`/`docker rm -f` or `systemctl reset-failed`).
- `observe(handle) -> RuntimeObservation`: Returns `Starting { handle }`, `Running { handle }`, `Unhealthy { handle, reason }`, `Stopped { exit_code }`, or `Unknown`.

All subprocess calls in `binary`, `container`, and `systemd` adapters execute through bounded helpers in `src/adapters/mod.rs` (`run_command_output` and `wait_child_bounded`) that return `CommandError::TimedOut` or `CommandError::Io`.

### Launch-Generation Fencing

Each call to `ServiceRegistry::begin_launch` increments `launch_generation` (`u64`) and allocates a monotonic `operation_id` (`u64`). All asynchronous completions (`record_start_for_generation`, `record_observation_for_generation`, `record_failure_for_generation`, `record_stop_for_generation`, `record_ready_for_generation`, `record_probe_failure_for_generation`) verify that `record.launch_generation == generation` before mutating state, rejecting late completions from superseded launches.

---

## 6. Operational HTTP Endpoints and Structured Lifecycle Logs

### Operational HTTP Endpoints (`SERVICE_CONTROLLER_HEALTH_PORT`, default `21324`)

- `GET /health`: Liveness probe; returns `200 OK` with `{"status": "ok"}`.
- `GET /ready`: Readiness probe; returns `200 OK` in active management states and `503 Service Unavailable` during initialization or shutdown.
- `GET /status`: Operational status snapshot (`ControllerStatusResponse`) containing `version`, `run_id`, `uptime_seconds`, `controller_state` (Layer 1), `system_health` (combined Layer 1 + Layer 2: `healthy`, `degraded`, or `faulted`), `service_count`, `publication_health`, `subscription_health`, and `services` (sorted by `id`).

### Structured Lifecycle Transition Events

Every accepted `ControllerState` or `ServiceState` change emits a structured `tracing` event (`target: "service_controller::lifecycle"`, `event_type = "lifecycle_transition"`) and appends a `LifecycleEvent` to the bounded registry ring buffer (`MAX_LIFECYCLE_EVENTS = 256`). Each event carries co-monotonic `sequence`, RFC-3339 `timestamp_utc`, and `elapsed_ms` fields plus `run_id`, `scope` (`controller` or `service`), `service_id`, `runtime`, `launch_generation`, `handle`, `operation_id`, `previous_state`, `new_state`, `cause`, `exit_code`, and `outcome` (`transitioned`, `ready`, `recovered`, `degraded`, `failed`, or `stopped`).
