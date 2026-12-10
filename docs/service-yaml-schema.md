# `service.yaml` Configuration Schema Reference

`service-controller` reads declarative YAML service definitions (`*.yaml` or `*.yml`) that describe identity, runtime execution adapter, dependencies, lifecycle policies, resource constraints, readiness probes, and Agile Mission Suite Government Reference Architecture (AMS GRA) interface metadata.

---

## Configuration Path Precedence

`service-controller` resolves its target file or directory using the following precedence order:

```text
CLI positional argument > SERVICE_CONTROLLER_SERVICES_DIR (fails fast if neither is set)
```

When given a directory path, `service-controller` loads all regular `*.yaml` and `*.yml` files in deterministic lexical filename order.

---

## Top-Level Fields

All `service.yaml` structs enforce strict schema validation (`#[serde(deny_unknown_fields)]`). Unknown keys at the root or any nested level fail admission before any service launches.

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `id` | string | yes | — | Unique service identifier (`1..=64` ASCII characters matching `[A-Za-z0-9_-]+`). Must not start with `-`. |
| `oms_service_id` | string | no | `id` | Optional alias matching inbound UCI `ServiceID.DescriptiveLabel` for fleet status ingestion. Must be non-empty, have no leading/trailing whitespace or control characters, avoid reserved controller self-echo labels, and be unique across all loaded definitions. |
| `runtime` | enum | yes | — | Runtime execution adapter: `binary`, `container`, `systemd`, or `http`. |
| `reference` | string | yes | — | Executable path (`binary`/`systemd`), container image reference (`container`), unit name (`systemd`), or target host/IP (`http`). Must not start with `-`. |
| `service_type` | string | no | `null` | Optional AMS GRA service classification (for example, `ams-gra-service`). |
| `version` | string | no | `null` | Declared service semantic or release version string. |
| `identity` | object | no | `null` | AMS GRA system and subsystem identity metadata (`system_name`, `subsystem_name`). |
| `command` | list of strings | no | `null` | Command arguments passed to the process, container, or transient systemd unit. Must not be empty (`[]`) when present. |
| `entrypoint` | list of strings | no | `null` | Entrypoint override (`container` and transient `systemd` units). Must not be empty (`[]`) when present. |
| `env` | list of strings | no | `null` | Environment variables formatted as `KEY=VALUE` where `KEY` matches `[A-Za-z_][A-Za-z0-9_]*`. |
| `network_mode` | string | no | `null` | Container network mode (`container` runtime only; for example, `bridge` or `host`). Mutually exclusive with `resources.networks`. |
| `ports` | list of strings | no | `null` | Container port mappings (`container` runtime only; `[host_ip:]host_port:container_port[/tcp\|/udp]`, `1..=65535`). |
| `volumes` | list of strings | no | `null` | Container volume mounts (`container` runtime only; `(/abs/host/path\|volume_name):/abs/container/path[:options]`). |
| `dependencies` | list of strings | no | `[]` | Upstream service `id` values that must reach `ready` before this service starts. |
| `lifecycle` | object | no | see below | Desired state, restart policy, and startup/shutdown timeout configuration. |
| `interfaces` | object | no | `null` | Open Mission Systems (OMS) and Multi-Function Aperture (MFA) Encapsulation Layer (MEL) declarations. |
| `resources` | object | no | `{}` | Compute, memory, and container network attachment declarations. |
| `health_check` | object | no | `{}` | HTTP readiness probe endpoint configuration (`port` and `path`). |
| `evidence` | object | no | `null` | Compliance and interface contract document path declarations (`compliance_doc`, `contracts_doc`). |

---

## `lifecycle` Section

| Key | Type | Required | Default | Accepted Values | Description |
|---|---|---|---|---|---|
| `lifecycle.desired_state` | enum | no | `running` | `running`, `stopped` | Target operational state. Services with `stopped` are registered and validated without launching. |
| `lifecycle.restart_policy` | enum | no | `on-failure` | `always`, `on-failure`, `never` | Automatic recovery policy when a supervised handle exits or fails. |
| `lifecycle.startup_timeout_seconds` | integer | no | `30` | `>= 1` | Maximum seconds a service may remain in `starting` or `running` before reaching `ready`. |
| `lifecycle.shutdown_timeout_seconds` | integer | no | `10` | `>= 1` | Grace period in seconds before escalating from `SIGTERM` to `SIGKILL` during stop. |

Restart policy behavior after a service reaches `ready`:

- `always`: Restart the service on any process or container exit, including clean `exit 0` stops (for example, an operator sending `SIGTERM` or `podman stop` directly to a managed daemon). Use `always` for long-lived services that must stay running while `desired_state: running`.
- `on-failure`: Treat post-`ready` exit code `0` (including clean `SIGTERM` exits that return `0`) as a clean completion (`stopped`) without restarting. Restart on non-zero exit codes or premature exit before reaching `ready`.
- `never`: Never restart automatically after failure or exit.

---

## `resources` Section

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `resources.cpu` | string | no | `null` | Decimal CPU core quota in `0.01..=1024.0` (for example, `"0.5"` or `"2"`). Supported for `container` and transient `systemd` units. |
| `resources.memory` | string | no | `null` | Positive integer bytes or positive integer with `Ki`, `Mi`, or `Gi` suffix (for example, `"512Mi"`). Supported for `container` and transient `systemd` units. |
| `resources.networks` | list of strings | no | `[]` | Named container networks to attach (`container` runtime only). Mutually exclusive with `network_mode`. |

---

## `health_check` Section

`health_check.port` and `health_check.path` must either both be set or both be omitted.

| Key | Type | Required | Default | Description |
|---|---|---|---|---|
| `health_check.host` | string | no | `127.0.0.1` (`reference` for `http`) | Target host or IP override for HTTP readiness probing. |
| `health_check.port` | integer | conditional | `null` | Target TCP port (`1..=65535`). Required when `runtime: http` or when `health_check.path` is set. |
| `health_check.path` | string | conditional | `null` | HTTP request path starting with `/` (must not contain whitespace or control characters). |

When both `health_check.port` and `health_check.path` are configured, the service uses `readiness_basis: http-probe`. Otherwise, the service uses `readiness_basis: runtime-only`.

---

## `identity`, `interfaces`, and `evidence` Sections

### `identity`

| Key | Type | Required | Description |
|---|---|---|---|
| `identity.system_name` | string | no | Parent AMS GRA system identifier (for example, `supercell`). |
| `identity.subsystem_name` | string | no | Subsystem identifier (for example, `supercell.subsystem.rf-fm-demod`). |

### `interfaces`

| Key | Type | Required | Description |
|---|---|---|---|
| `interfaces.oms.protocol` | string | no | OMS messaging protocol binding (for example, `owp` or `cal`). |
| `interfaces.oms.service_id` | string | no | Logical OMS service identifier. |
| `interfaces.oms.publish` | list of strings | no | OMS topics or message types published by this service (`[]` by default). |
| `interfaces.oms.subscribe` | list of strings | no | OMS topics or message types subscribed to by this service (`[]` by default). |
| `interfaces.mel.type` | string | no | MEL interface classification (for example, `rf`, `ir`, or `common`). |
| `interfaces.mel.library` | string | no | Path to the MEL shared library (`.so`). |

### `evidence`

| Key | Type | Required | Description |
|---|---|---|---|
| `evidence.compliance_doc` | string | no | Relative or bundle path to the compliance assessment document. |
| `evidence.contracts_doc` | string | no | Relative or bundle path to the interface contract document. |

---

## Runtime Mode Compatibility Matrix

Admission validation rejects configuration fields that do not apply to the selected `runtime`:

| Field | `binary` | `container` | `systemd` (transient) | `systemd` (`.service`) | `http` |
|---|:---:|:---:|:---:|:---:|:---:|
| `command` | allowed | allowed | allowed | rejected | rejected |
| `entrypoint` | rejected | allowed | allowed | rejected | rejected |
| `env` | allowed | allowed | allowed | rejected | rejected |
| `network_mode` | rejected | allowed | rejected | rejected | rejected |
| `ports` | rejected | allowed | rejected | rejected | rejected |
| `volumes` | rejected | allowed | rejected | rejected | rejected |
| `resources.{cpu,memory}` | rejected | allowed | allowed | rejected | rejected |
| `resources.networks` | rejected | allowed | rejected | rejected | rejected |
| `health_check.{port,path}` | allowed | allowed | allowed | allowed | **required** |

### Container Runtime Selection (`runtime: container`)

Container CLI selection is a controller-level setting (parity with `getting-started/install.sh`) resolved once at startup using strict `ENV > PATH` precedence with no hardcoded fallback:

1. `SERVICE_CONTROLLER_CONTAINER_RUNTIME` (if set; accepts only `podman` or `docker`, case-insensitive, failing fast at startup on invalid values)
2. `CONTAINER_RUNTIME` (if set; same validation and fail-fast rule)
3. `PATH` auto-detection: `podman` if installed, else `docker` if installed
4. None: non-container (`binary`, `systemd`, `http`) deployments still start cleanly, while launching a `runtime: container` service fails immediately with an actionable error.

### Operational Host Account Guidance for `binary` Runtime

`BinaryAdapter` passes all `KEY=VALUE` entries declared in `env` directly to the spawned child process environment so `binary`, `container`, and transient `systemd` adapters behave uniformly. Because `service.yaml` files are trusted operator inputs, run `service-controller` under a dedicated unprivileged host service account when supervising bare-metal `binary` workloads.

### Volume Mount Boundary Rules for `container` Runtime

`ContainerAdapter` enforces strict host-path boundary checks on `volumes` entries at admission:

- The source must be either an absolute host path (`/path/on/host`) or a valid named volume (`[A-Za-z0-9][A-Za-z0-9._-]*`), and the destination must be an absolute container path (`/path/in/container`), without `..` traversal segments.
- Sensitive host paths (`/`, `/etc`, `/proc`, `/sys`, `/dev`, `/boot`, `/root`, `/var/run`, `/run`, `/usr`, `/bin`, `/sbin`, `/lib`, `/lib64`) and container engine sockets (`docker.sock`, `podman.sock`) are rejected.

---

## Admission Validation Rules

Before launching any service, `service-controller` validates all loaded definitions and fails fast (`ControllerState::Faulted`, exit code `1`) if any check fails:

1. **Filesystem safety:** Rejects symbolic links, non-regular files, and files exceeding `1 MiB` (`1,048,576` bytes).
2. **Schema strictness:** Rejects unknown YAML fields and collects all field-level violations for a file in a single diagnostic error naming the source file path.
3. **Cross-file collision checks:**
   - Duplicate `id` values across files.
   - Duplicate effective `oms_service_id` values (`oms_service_id` or fallback `id`) across files.
   - Duplicate resolved systemd unit names (`<reference>` for `.service` units or `service-controller-<id>.service` for transient units).
   - Duplicate host TCP/UDP port bindings (`ports`), duplicate `health_check.port` values, cross-service port collisions, or collisions with `SERVICE_CONTROLLER_HEALTH_PORT` (`21324` by default).
4. **Dependency graph validation:** Rejects missing upstream `dependencies`, self-dependencies, and circular dependency cycles via Kahn's topological sort.

---

## Complete Examples by Runtime Mode

### 1. Native Host Process (`runtime: binary`)

See [`examples/binary/01-heartbeat-worker.service.yaml`](../examples/binary/01-heartbeat-worker.service.yaml):

```yaml
id: heartbeat-worker
runtime: binary
reference: sleep
command:
  - "60"
dependencies: []
lifecycle:
  desired_state: running
  restart_policy: always
  startup_timeout_seconds: 30
  shutdown_timeout_seconds: 10
```

### 2. OCI Container (`runtime: container`)

See [`examples/container/01-container-worker.service.yaml`](../examples/container/01-container-worker.service.yaml):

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
resources:
  cpu: "1"
  memory: "512Mi"
  networks:
    - hwsk-devkit
```

### 3. Systemd Unit (`runtime: systemd`)

See [`examples/systemd/01-systemd-worker.service.yaml`](../examples/systemd/01-systemd-worker.service.yaml):

```yaml
id: systemd-worker
runtime: systemd
reference: sleep
command:
  - "300"
env:
  - DEMO_VAR=systemd-runtime
dependencies: []
lifecycle:
  desired_state: running
  restart_policy: always
  startup_timeout_seconds: 10
  shutdown_timeout_seconds: 10
```

### 4. External HTTP Readiness Monitor (`runtime: http`)

See [`examples/http/01-http-endpoint-monitor.service.yaml`](../examples/http/01-http-endpoint-monitor.service.yaml):

```yaml
id: http-endpoint-monitor
runtime: http
reference: 127.0.0.1
dependencies: []
lifecycle:
  desired_state: running
  restart_policy: always
  startup_timeout_seconds: 30
health_check:
  port: 21312
  path: /health
```
