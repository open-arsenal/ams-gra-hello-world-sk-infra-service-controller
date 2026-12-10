# service-controller

[![Pipeline Status](https://img.shields.io/gitlab/pipeline-status/open-arsenal/ams-gra/hello-world-sk/infra/service-controller?branch=main)](https://gitlab.com/open-arsenal/ams-gra/hello-world-sk/infra/service-controller/-/pipelines)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

![service-controller starting dependency waves, detecting killed Podman containers, recovering services automatically, and draining cleanly on SIGTERM](docs/assets/lifecycle-recovery-demo.webm)

> Service lifecycle controller for the Agile Mission Suite Government Reference Architecture (AMS GRA) Mission Agnostic Service Infrastructure (MASI) that reads Minimum Procurable Unit (MPU) service definitions, tracks execution state, reconciles desired service state with runtime observations, and publishes aggregated Universal Command and Control Interface (UCI) subsystem health and Built-In Test (BIT) status over Open Mission Systems (OMS) Critical Abstraction Layer (CAL) and OMS WebSocket Protocol (OWP) interfaces.

## Table of Contents

- [Features](#features)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Configuration](#configuration)
- [CI/CD Variables](#cicd-variables)
- [Basic Usage](#basic-usage)
- [Advanced Usage](#advanced-usage)
- [Architecture](#architecture)
- [Contributing](#contributing)
- [License](#license)

## Features

- **Orthogonal health planes (Layer 1 vs Layer 2):** Layer 1 (`controller_state`, per-service `lifecycle_state`, and `readiness_state`) owns runtime execution, dependency ordering, and bounded crash recovery. Layer 2 (`functional_status`: `unobserved`, `nominal`, `degraded`, `failed`, `stale`) observes inbound typed UCI v2.5 `ServiceStatus`/`SubsystemStatus` telemetry for opted-in services and combines with Layer 1 into top-level `system_health` (`healthy`, `degraded`, `faulted`) and outbound UCI status without mutating Layer 1 lifecycle state or triggering restarts.
- **Explicit configuration (`ENV > config file`, zero implicit defaults):** Enabling the Sleet/OWP bridge (`SERVICE_CONTROLLER_SLEET_WS_URL` / `SLEET_WS_URL`) fails fast unless all four UCI identity variables (`NAMESPACE_UUID`, `MISSION_NAME`, `SYSTEM_NAME`, `SERVICE_CONTROLLER_UCI_MODE`) are explicitly set. Per-service OMS status monitoring is opt-in only via `interfaces.oms.publish` (`ServiceStatus` or `SubsystemStatus`) paired with an explicit `interfaces.oms.service_id` (or matching `oms_service_id`).
- **Focused MASI scope:** `service-controller` focuses on deterministic runtime lifecycle supervision, dependency-ordered startup/shutdown, readiness verification, fleet health aggregation, and controller-unique `OperatorNotification` alerts (process crashes/recoveries and stale OMS telemetry). It defers mission-specific remediation, live functional-fault alerting, and time-phased mission orchestration to other MASI and mission-management services.
- Parses `service.yaml` deployment and interface declarations, including OMS messaging and Multi-Function Aperture (MFA) Encapsulation Layer (MEL) bindings.
- Controls process, container, systemd unit, and external HTTP monitor execution via binary, container (Podman/Docker), systemd, and HTTP runtime adapters.
- Tracks service execution state in a thread-safe registry and reconciles desired state with observed runtime status.
- Exposes operational `/health`, `/ready`, and `/status` Hypertext Transfer Protocol (HTTP) probe endpoints.

## Prerequisites

- Rust 1.98.1 (see `rust-toolchain.toml`)
- Make
- Podman or Docker (for containerized execution)

## Installation

Clone the repository and build the binary using the Makefile:

```bash
git clone https://gitlab.com/open-arsenal/ams-gra/hello-world-sk/infra/service-controller.git
cd service-controller
make host-build
```

The compiled binary will be placed at `./target/debug/service-controller`.

## Configuration

Services declare identity, runtime adapter, resource allocations, and health parameters in `service.yaml` files or directories (`./services.d`, `examples/binary`, `examples/container`, `examples/systemd`, or `examples/http`). See the complete [`service.yaml` Configuration Schema Reference](docs/service-yaml-schema.md) and [Lifecycle State Machine and Runtime Adapter Reference](docs/lifecycle-state-machine.md) for all supported fields, validation rules, and state transition semantics:

```yaml
id: container-worker
runtime: container
reference: quay.io/almalinuxorg/almalinux:10.2-20261114
command:
  - sleep
  - "60"
dependencies: []
lifecycle:
  desired_state: running
  restart_policy: always
  startup_timeout_seconds: 30
  shutdown_timeout_seconds: 10
interfaces:
  oms:
    service_id: container-worker # required when opting into ServiceStatus or SubsystemStatus
    publish:
      - ServiceStatus
resources:
  cpu: "1"
  memory: "512Mi"
  networks:
    - hwsk-devkit
```

Per-service OMS functional status ingestion is strictly opt-in: a service is monitored on Layer 2 only when `interfaces.oms.publish` explicitly declares `ServiceStatus` or `SubsystemStatus` and provides an explicit `interfaces.oms.service_id` (or matching top-level `oms_service_id`, never falling back to `id`). Inbound typed UCI status updates populate `functional_status` (`unobserved`, `nominal`, `degraded`, `failed`, `stale`), which rolls into `/status` (`system_health`) and outbound UCI `ServiceStatus`/`SubsystemStatus` without altering Layer 1 `controller_state`/`lifecycle_state` or triggering restarts.

### Environment Variables

`--health-check` uses the same validated controller settings as the server. If those settings are invalid, it exits unsuccessfully without making a request. A missing health-port override selects the documented default; an invalid configuration does not.

When `SERVICE_CONTROLLER_SLEET_WS_URL` or `SLEET_WS_URL` is set, all four UCI identity variables (`NAMESPACE_UUID`, `MISSION_NAME`, `SYSTEM_NAME`, and `SERVICE_CONTROLLER_UCI_MODE`) must be explicitly configured — there are zero hardcoded defaults:

```bash
export SLEET_WS_URL=ws://127.0.0.1:21402/owp
export NAMESPACE_UUID=550e8400-e29b-41d4-a716-446655440000
export MISSION_NAME=demo-mission
export SYSTEM_NAME=demo-system
export SERVICE_CONTROLLER_UCI_MODE=SIMULATION
```

| Variable | Default | Description |
|---|---|---|
| `SERVICE_CONTROLLER_HEALTH_ADDRESS` | `127.0.0.1` (`0.0.0.0` in `Containerfile`) | Operational HTTP probe server bind IP (IPv4/IPv6; fallback: `HEALTH_ADDRESS`; override to `127.0.0.1` for `--network host` container runs) |
| `SERVICE_CONTROLLER_HEALTH_PORT` | `21324` | Operational HTTP probe server port (fallback: `HEALTH_PORT`) |
| `HEALTH_PORT` | `21324` | Fallback health probe server port |
| `RUST_LOG` | `service_controller=info` | Tracing filter directive (precedence: `RUST_LOG` > `SERVICE_CONTROLLER_LOG_LEVEL` > `service_controller=info`). Container stdout/stderr streams log at `INFO` with `stream` metadata; binary/systemd stderr logs at `WARN`. |
| `SERVICE_CONTROLLER_LOG_LEVEL` | `service_controller=info` | Fallback tracing filter when `RUST_LOG` is unset |
| `SERVICE_CONTROLLER_LOG_FORMAT` | `text` | Log format (`text` or `json`; fallback: `LOG_FORMAT`) |
| `SERVICE_CONTROLLER_SERVICES_DIR` | *(required unless CLI `[PATH]` is set)* | Target directory or file path for service definitions when no CLI `[PATH]` argument is provided (no implicit fallback) |
| `SERVICE_CONTROLLER_CONTAINER_RUNTIME` | auto-detect (`podman` > `docker` in `PATH`) | Explicit OCI container runtime (`podman` or `docker`; fails fast on invalid values; fallback: `CONTAINER_RUNTIME`). Matches `getting-started/install.sh` (`ENV > PATH`, no hardcoded fallback). |
| `CONTAINER_RUNTIME` | auto-detect (`podman` > `docker` in `PATH`) | Fallback OCI container runtime override (`podman` or `docker`), matching `getting-started/install.sh` |
| `SERVICE_CONTROLLER_SYSTEMD_MODE` | `system` | Systemd operation mode (`system` or `user`) |
| `SYSTEMCTL_BIN` | `systemctl` | Path or binary name for systemctl |
| `JOURNALCTL_BIN` | `journalctl` | Path or binary name for journalctl |
| `SYSTEMD_RUN_BIN` | `systemd-run` | Path or binary name for systemd-run |
| `SERVICE_CONTROLLER_SLEET_WS_URL` | (none — bridge disabled) | Sleet OWP WebSocket URL (`ws://...` only; plaintext transport, out-of-band transport security) enabling UCI v2.5 status publication and fleet status ingestion on Sleet's canonical `mission.*` topics (`mission.service-status`, `mission.subsystem-status`, `mission.operator-notification`; fallback: `SLEET_WS_URL`) |
| `SLEET_WS_URL` | (none — bridge disabled) | Fallback Sleet OWP WebSocket URL (`ws://...` only) |
| `SERVICE_CONTROLLER_OMS_PUBLISH_INTERVAL_SECS` | `5` | Periodic Sleet/OWP UCI status publication interval in seconds (`>= 1`) |
| `NAMESPACE_UUID` | *(required when OMS bridge enabled)* | UUIDv5 namespace for deterministic UCI identity derivation (override: `SERVICE_CONTROLLER_NAMESPACE_UUID`; no default) |
| `MISSION_NAME` | *(required when OMS bridge enabled)* | Mission name used in `MessageHeader.MissionID` and deterministic UCI UUIDv5 identity derivation; does not change Sleet's fixed `mission.*` bus topic names (override: `SERVICE_CONTROLLER_MISSION_NAME`; no default) |
| `SYSTEM_NAME` | *(required when OMS bridge enabled)* | Parent AMS GRA system name used in UCI identity derivation and outbound headers (override: `SERVICE_CONTROLLER_SYSTEM_NAME`; no default) |
| `SERVICE_CONTROLLER_UCI_MODE` | *(required when OMS bridge enabled)* | UCI `MessageHeader.Mode` value (`LIVE`, `SIMULATION`, `EXERCISE`, or `NONEXERCISE_SIMULATION`; no default) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | (none) | OpenTelemetry Protocol (OTLP) exporter endpoint for distributed tracing |

## CI/CD Variables

The GitLab Continuous Integration/Continuous Delivery (CI/CD) pipeline uses the standard Hello World Starter Kit (HWSK) component and predefined variables below, including Static Application Security Testing (SAST), container scanning, and Software Bill of Materials (SBOM) generation:

| Variable | Default (`gitlab.com`) | Description |
|---|---|---|
| `HELLO_WORLD_SK_NAMESPACE` | `open-arsenal/ams-gra/hello-world-sk` | Root group namespace path for HWSK repositories and CI components |
| `OPEN_ARSENAL_NAMESPACE` | `open-arsenal` | Root group namespace path for Open Arsenal standard specifications |
| `RUNNER_TAG_LINUX_AMD64_SMALL` | `saas-linux-small-amd64` | Runner tag for small `linux/amd64` CI jobs |
| `RUNNER_TAG_LINUX_AMD64_MEDIUM` | `saas-linux-medium-amd64` | Runner tag for medium `linux/amd64` CI jobs |
| `RUNNER_TAG_LINUX_AMD64_LARGE` | `saas-linux-large-amd64` | Runner tag for large `linux/amd64` CI jobs |
| `RUNNER_TAG_LINUX_ARM64_SMALL` | `saas-linux-small-arm64` | Runner tag for small `linux/arm64` CI jobs |
| `RUNNER_TAG_LINUX_ARM64_MEDIUM` | `saas-linux-medium-arm64` | Runner tag for medium `linux/arm64` CI jobs |
| `RUNNER_TAG_LINUX_ARM64_LARGE` | `saas-linux-large-arm64` | Runner tag for large `linux/arm64` CI jobs |
| `CI_SERVER_FQDN` | `gitlab.com` | GitLab server hostname used for CI component includes and repository clones |
| `CI_API_V4_URL` | `https://gitlab.com/api/v4` | GitLab REST API v4 endpoint for package registry and release operations |
| `CI_REGISTRY` | `registry.gitlab.com` | Container registry hostname for image builds and manifest publication |
| `CI_JOB_TOKEN` | *(CI predefined)* | Ephemeral CI job authentication token for repository and registry access |

## Basic Usage

Run static code analysis and test suite:

```bash
make host-gate
```

Start `service-controller` on the host against the `binary` runtime example directory:

```bash
./target/debug/service-controller examples/binary
```

Verify controller operational health:

```bash
curl http://localhost:21324/health
curl http://localhost:21324/ready
curl http://localhost:21324/status
```

## Advanced Usage

Run the standalone container runtime example directory (uses `SERVICE_CONTROLLER_CONTAINER_RUNTIME` / `CONTAINER_RUNTIME`, else auto-detects `podman` > `docker` in `PATH`):

```bash
./target/debug/service-controller examples/container
```

Run the systemd runtime example directory:

```bash
./target/debug/service-controller examples/systemd
```

Run the external HTTP readiness monitor example directory:

```bash
./target/debug/service-controller examples/http
```

Run containerized using Compose:

```bash
make compose-build-up
```

Run in a source-mounted development container:

```bash
make dev-gate
```

## Architecture

```mermaid
flowchart TD
    Yaml[service.yaml Definitions] -->|Parse| Config[Config Module]
    Config --> Registry[Service Registry]
    Registry --> Reconciler[Lifecycle Reconciler]
    Reconciler -->|Execute| Adapter[Runtime Adapters: Binary / Container / Systemd / HTTP]
    Adapter --> Runtime[Managed Processes, Containers & Units]
    Runtime --> HealthEngine[Health Aggregation Engine]
    HealthEngine -->|Map| UCI[UCI SubsystemStatus]
    Registry --> Probe[HTTP Probe Server :21324]
```

The controller consists of five core components:

1. `config`: Parses and validates `service.yaml` deployment schemas.
2. `adapters`: Interfaces with binary processes, OCI containers (Podman/Docker), systemd units, and external HTTP endpoints.
3. `registry`: Provides a thread-safe registry tracking service records and top-level controller state.
4. `lifecycle`: Runs the background reconciliation loop to monitor and restart failed services.
5. `health`: Aggregates observations into system health metrics and exposes HTTP probe endpoints.

## Contributing

Please refer to the [Contributing Guide](CONTRIBUTING.md) for guidelines on code formatting, quality gates, and testing requirements.

## License

Apache-2.0 — see [LICENSE](LICENSE) for details.
