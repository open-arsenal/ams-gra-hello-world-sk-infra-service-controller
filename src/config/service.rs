//! Service definition model for `service.yaml` schema parsing and admission validation.

use serde::{Deserialize, Serialize};
use std::path::Path;
use thiserror::Error;

const MAX_CONFIG_FILE_SIZE: u64 = 1_048_576; // 1 MiB

/// Individual field validation failure within a service configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationIssue {
    /// Configuration field path (e.g. `resources.cpu` or `volumes[0]`).
    pub field: String,
    /// Detailed validation failure reason.
    pub reason: String,
}

impl std::fmt::Display for ValidationIssue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.field, self.reason)
    }
}

/// Errors that occur during service configuration loading, parsing, or admission validation.
#[derive(Debug, Error)]
pub enum ConfigError {
    /// Failed to read configuration file.
    #[error("Failed to read file '{path}': {source}")]
    ReadFile {
        /// Target file path.
        path: String,
        /// Underlying Input/Output (I/O) error.
        source: std::io::Error,
    },
    /// File size exceeds maximum allowed limit.
    #[error("File '{path}' exceeds maximum size limit of {limit} bytes")]
    FileTooLarge {
        /// Target file path.
        path: String,
        /// Maximum allowed limit in bytes.
        limit: u64,
    },
    /// Failed to parse YAML Ain't Markup Language (YAML) payload.
    #[error(
        "Failed to parse YAML content{}: {source}",
        path.as_deref()
            .map_or_else(String::new, |p| format!(" in '{p}'"))
    )]
    ParseYaml {
        /// Optional source file path when loaded from disk.
        path: Option<String>,
        /// Underlying YAML deserialization error.
        source: Box<serde_saphyr::Error>,
    },
    /// Service definition failed schema or runtime admission validation.
    #[error(
        "Invalid service configuration{}{}: {reason}",
        service
            .as_deref()
            .map_or_else(String::new, |s| format!(" for service '{s}'")),
        path.as_deref()
            .map_or_else(String::new, |p| format!(" in '{p}'"))
    )]
    InvalidConfiguration {
        /// Optional source file path when loaded from disk.
        path: Option<String>,
        /// Optional service identifier.
        service: Option<String>,
        /// Summary validation failure reason.
        reason: String,
        /// Structured list of individual field validation issues.
        issues: Vec<ValidationIssue>,
    },
    /// Duplicate service identifier declared across configuration set.
    #[error(
        "Duplicate service identifier '{id}' declared in configuration set{}{}",
        first_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (first in '{p}')")),
        second_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (duplicate in '{p}')"))
    )]
    DuplicateServiceId {
        /// Duplicated service identifier.
        id: String,
        /// Optional file path of first declaration.
        first_path: Option<String>,
        /// Optional file path of duplicate declaration.
        second_path: Option<String>,
    },
    /// Duplicate effective Open Mission Systems (OMS) service identifier across configuration set.
    #[error(
        "Duplicate effective oms_service_id '{oms_service_id}' between services '{first_service}'{} and '{second_service}'{}",
        first_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (in '{p}')")),
        second_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (in '{p}')"))
    )]
    DuplicateOmsServiceId {
        /// Colliding effective OMS service identifier.
        oms_service_id: String,
        /// First service claiming the effective OMS service identifier.
        first_service: String,
        /// Optional file path of first service.
        first_path: Option<String>,
        /// Second service claiming the same effective OMS service identifier.
        second_service: String,
        /// Optional file path of second service.
        second_path: Option<String>,
    },
    /// Multiple services target the same runtime execution handle, unit, or port.
    #[error(
        "Runtime target collision on '{target}' between services '{first_service}'{} and '{second_service}'{}",
        first_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (in '{p}')")),
        second_path
            .as_deref()
            .map_or_else(String::new, |p| format!(" (in '{p}')"))
    )]
    TargetCollision {
        /// First service claiming the runtime target.
        first_service: String,
        /// Optional file path of first service.
        first_path: Option<String>,
        /// Second service claiming the same runtime target.
        second_service: String,
        /// Optional file path of second service.
        second_path: Option<String>,
        /// Colliding runtime target (e.g. systemd unit name or host port).
        target: String,
    },
    /// Dependency declared by service was not found in service definitions.
    #[error("Service '{service}' depends on unknown service '{dependency}'")]
    MissingDependency {
        /// Service declaring the dependency.
        service: String,
        /// Missing dependency service ID.
        dependency: String,
    },
    /// Circular dependency loop detected.
    #[error("Circular dependency detected involving service '{service}'")]
    CircularDependency {
        /// Service involved in the dependency cycle.
        service: String,
    },
}

impl ConfigError {
    /// Emit structured `tracing::error!` diagnostic records describing this configuration failure.
    #[allow(clippy::too_many_lines)]
    pub fn log_error(&self) {
        match self {
            Self::ReadFile { path, source } => {
                tracing::error!(
                    path = %path,
                    error = %source,
                    "Admission failed: unable to read service configuration path"
                );
            }
            Self::FileTooLarge { path, limit } => {
                tracing::error!(
                    path = %path,
                    limit_bytes = *limit,
                    "Admission failed: service configuration file exceeds maximum size limit"
                );
            }
            Self::ParseYaml { path, source } => {
                tracing::error!(
                    path = path.as_deref().unwrap_or("<inline>"),
                    error = %source,
                    "Admission failed: malformed YAML or unknown configuration field"
                );
            }
            Self::InvalidConfiguration {
                path,
                service,
                reason,
                issues,
            } => {
                let path_str = path.as_deref().unwrap_or("<inline>");
                let svc_str = service.as_deref().unwrap_or("<unnamed>");
                if issues.is_empty() {
                    tracing::error!(
                        path = path_str,
                        service = svc_str,
                        reason = %reason,
                        "Admission failed: invalid service configuration"
                    );
                } else {
                    for issue in issues {
                        tracing::error!(
                            path = path_str,
                            service = svc_str,
                            field = %issue.field,
                            reason = %issue.reason,
                            "Admission failed: invalid service configuration field"
                        );
                    }
                }
            }
            Self::DuplicateServiceId {
                id,
                first_path,
                second_path,
            } => {
                tracing::error!(
                    service = %id,
                    first_path = first_path.as_deref().unwrap_or("<inline>"),
                    second_path = second_path.as_deref().unwrap_or("<inline>"),
                    "Admission failed: duplicate service identifier in configuration set"
                );
            }
            Self::DuplicateOmsServiceId {
                oms_service_id,
                first_service,
                first_path,
                second_service,
                second_path,
            } => {
                tracing::error!(
                    oms_service_id = %oms_service_id,
                    first_service = %first_service,
                    first_path = first_path.as_deref().unwrap_or("<inline>"),
                    second_service = %second_service,
                    second_path = second_path.as_deref().unwrap_or("<inline>"),
                    "Admission failed: duplicate effective oms_service_id in configuration set"
                );
            }
            Self::TargetCollision {
                first_service,
                first_path,
                second_service,
                second_path,
                target,
            } => {
                tracing::error!(
                    target = %target,
                    first_service = %first_service,
                    first_path = first_path.as_deref().unwrap_or("<inline>"),
                    second_service = %second_service,
                    second_path = second_path.as_deref().unwrap_or("<inline>"),
                    "Admission failed: runtime target or port collision between services"
                );
            }
            Self::MissingDependency {
                service,
                dependency,
            } => {
                tracing::error!(
                    service = %service,
                    missing_dependency = %dependency,
                    "Admission failed: service references an unknown dependency"
                );
            }
            Self::CircularDependency { service } => {
                tracing::error!(
                    service = %service,
                    "Admission failed: circular dependency detected in service graph"
                );
            }
        }
    }
}

/// Runtime engine type for service execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeType {
    /// Direct binary process execution.
    #[default]
    Binary,
    /// OCI container execution (`podman` or `docker`, selected via controller configuration / PATH).
    Container,
    /// Systemd unit execution.
    Systemd,
    /// External HTTP endpoint readiness monitoring without local process execution.
    Http,
}

impl RuntimeType {
    /// Return the canonical string representation (`"binary"`, `"container"`, `"systemd"`, or `"http"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::Container => "container",
            Self::Systemd => "systemd",
            Self::Http => "http",
        }
    }
}

impl std::fmt::Display for RuntimeType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Desired execution state for a managed service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum DesiredState {
    /// Service should be started and kept running.
    #[default]
    Running,
    /// Service should remain stopped.
    Stopped,
}

impl DesiredState {
    /// Return the canonical string representation (`"running"` or `"stopped"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }
}

impl std::fmt::Display for DesiredState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Automatic restart policy when a managed service exits or fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum RestartPolicy {
    /// Never automatically restart the service.
    Never,
    /// Restart the service only when it fails or exits non-zero.
    #[default]
    OnFailure,
    /// Always restart the service regardless of exit status.
    Always,
}

impl RestartPolicy {
    /// Return the canonical string representation (`"never"`, `"on-failure"`, or `"always"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Never => "never",
            Self::OnFailure => "on-failure",
            Self::Always => "always",
        }
    }
}

impl std::fmt::Display for RestartPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Service declaration matching the `service.yaml` schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceDefinition {
    /// Unique service identifier.
    pub id: String,
    /// Optional Open Mission Systems (OMS) service identifier alias used to match inbound UCI status messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oms_service_id: Option<String>,
    /// Runtime type for execution.
    pub runtime: RuntimeType,
    /// Executable path or container image reference.
    pub reference: String,
    /// Optional service classification type (e.g. `ams-gra-service`).
    #[serde(default)]
    pub service_type: Option<String>,
    /// Optional service version string (e.g. `v2026.06.01`).
    #[serde(default)]
    pub version: Option<String>,
    /// Agile Mission Suite Government Reference Architecture (AMS GRA) system and subsystem identity metadata.
    #[serde(default)]
    pub identity: Option<SystemIdentity>,
    /// Interface declarations (Open Mission Systems (OMS) topics and Multi-Function Aperture (MFA) Encapsulation Layer (MEL) bindings).
    #[serde(default)]
    pub interfaces: Option<InterfacesConfig>,
    /// Compliance and contract document references.
    #[serde(default)]
    pub evidence: Option<EvidenceConfig>,
    /// Executable arguments or container override command.
    #[serde(default)]
    pub command: Option<Vec<String>>,
    /// Container entrypoint override.
    #[serde(default)]
    pub entrypoint: Option<Vec<String>>,
    /// Network mode (e.g. `host` or `bridge`).
    #[serde(default)]
    pub network_mode: Option<String>,
    /// Environment variables for execution (KEY=VALUE).
    #[serde(default)]
    pub env: Option<Vec<String>>,
    /// Container port mappings (`host_port:container_port`).
    #[serde(default)]
    pub ports: Option<Vec<String>>,
    /// Container volume mounts (`host_path:container_path`).
    #[serde(default)]
    pub volumes: Option<Vec<String>>,
    /// Dependencies required before service startup.
    #[serde(default)]
    pub dependencies: Vec<String>,
    /// Lifecycle configuration.
    #[serde(default)]
    pub lifecycle: LifecycleConfig,
    /// Resource allocations.
    #[serde(default)]
    pub resources: ResourceConfig,
    /// Health check options.
    #[serde(default)]
    pub health_check: HealthCheckConfig,
    /// Source file path when loaded from disk (not serialized in YAML).
    #[serde(skip)]
    pub source_path: Option<String>,
}

/// AMS GRA system and subsystem identity metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SystemIdentity {
    /// Parent system name (e.g. `supercell`).
    pub system_name: Option<String>,
    /// Subsystem name (e.g. `supercell.subsystem.rf-fm-demod`).
    pub subsystem_name: Option<String>,
}

/// Interface declarations for Open Mission Systems (OMS) messaging and Multi-Function Aperture (MFA) Encapsulation Layer (MEL) bindings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct InterfacesConfig {
    /// OMS messaging interface details.
    pub oms: Option<OmsInterfaceConfig>,
    /// Multi-Function Aperture (MFA) Encapsulation Layer (MEL) interface details.
    pub mel: Option<MelInterfaceConfig>,
}

/// OMS messaging topics and protocol configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct OmsInterfaceConfig {
    /// Messaging protocol (e.g. `owp` for OMS WebSocket Protocol (OWP)).
    pub protocol: Option<String>,
    /// Logical OMS service ID.
    pub service_id: Option<String>,
    /// Topics or message types published by this service.
    #[serde(default)]
    pub publish: Vec<String>,
    /// Topics or message types subscribed by this service.
    #[serde(default)]
    pub subscribe: Vec<String>,
}

/// Multi-Function Aperture (MFA) Encapsulation Layer (MEL) binding configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct MelInterfaceConfig {
    /// MEL type (e.g. `rf`, `ir`, `common`).
    #[serde(rename = "type")]
    pub mel_type: Option<String>,
    /// Path to shared library (`.so`).
    pub library: Option<String>,
}

/// Compliance and contract document references.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct EvidenceConfig {
    /// Path to compliance assessment document.
    pub compliance_doc: Option<String>,
    /// Path to interface contract document.
    pub contracts_doc: Option<String>,
}

/// Lifecycle management settings for a service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleConfig {
    /// Desired execution state (`running` or `stopped`).
    #[serde(default)]
    pub desired_state: DesiredState,
    /// Restart policy on failure (`never`, `on-failure`, or `always`).
    #[serde(default)]
    pub restart_policy: RestartPolicy,
    /// Startup timeout in seconds.
    #[serde(default = "default_startup_timeout")]
    pub startup_timeout_seconds: u32,
    /// Shutdown timeout in seconds.
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_seconds: u32,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            desired_state: DesiredState::Running,
            restart_policy: RestartPolicy::OnFailure,
            startup_timeout_seconds: default_startup_timeout(),
            shutdown_timeout_seconds: default_shutdown_timeout(),
        }
    }
}

const fn default_startup_timeout() -> u32 {
    30
}

const fn default_shutdown_timeout() -> u32 {
    10
}

/// Resource allocation settings for a service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ResourceConfig {
    /// Central Processing Unit (CPU) request.
    pub cpu: Option<String>,
    /// Memory request.
    pub memory: Option<String>,
    /// Network attachments (e.g. `asb`, `abb`, `management`).
    #[serde(default)]
    pub networks: Vec<String>,
}

/// Health check endpoints and ports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct HealthCheckConfig {
    /// Optional target host or IP override (defaults to `127.0.0.1`, or `reference` for `http` runtime).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Hypertext Transfer Protocol (HTTP) health check port.
    pub port: Option<u16>,
    /// Health endpoint path.
    pub path: Option<String>,
}

impl Default for ServiceDefinition {
    fn default() -> Self {
        Self {
            id: String::new(),
            oms_service_id: None,
            runtime: RuntimeType::Binary,
            reference: String::new(),
            service_type: None,
            version: None,
            identity: None,
            interfaces: None,
            evidence: None,
            command: None,
            entrypoint: None,
            network_mode: None,
            env: None,
            ports: None,
            volumes: None,
            dependencies: Vec::new(),
            lifecycle: LifecycleConfig::default(),
            resources: ResourceConfig::default(),
            health_check: HealthCheckConfig::default(),
            source_path: None,
        }
    }
}

fn is_valid_env_assignment(entry: &str) -> bool {
    if entry.contains('\0') {
        return false;
    }
    let Some((key, _value)) = entry.split_once('=') else {
        return false;
    };
    !key.is_empty()
        && !key.starts_with(|c: char| c.is_ascii_digit())
        && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_valid_cpu_spec(cpu: &str) -> bool {
    if cpu.is_empty() || cpu.starts_with('.') || cpu.ends_with('.') {
        return false;
    }
    let mut dot_count = 0usize;
    for ch in cpu.chars() {
        if ch == '.' {
            dot_count += 1;
            if dot_count > 1 {
                return false;
            }
        } else if !ch.is_ascii_digit() {
            return false;
        }
    }
    cpu.parse::<f64>()
        .is_ok_and(|val| val.is_finite() && (0.01..=1024.0).contains(&val))
}

fn host_port_key(port_spec: &str) -> Option<String> {
    let trimmed = port_spec.trim();
    let (base, proto) = match trimmed.split_once('/') {
        Some((p, proto)) => (p, proto),
        None => (trimmed, "tcp"),
    };
    let parts: Vec<&str> = base.split(':').collect();
    match parts.as_slice() {
        [host_port, _container_port] => Some(format!("host-port:{host_port}/{proto}")),
        [_host_ip, host_port, _container_port] => Some(format!("host-port:{host_port}/{proto}")),
        _ => None,
    }
}

fn is_valid_memory_spec(memory: &str) -> bool {
    if memory.is_empty() {
        return false;
    }
    let numeric_part = memory
        .strip_suffix("Ki")
        .or_else(|| memory.strip_suffix("Mi"))
        .or_else(|| memory.strip_suffix("Gi"))
        .unwrap_or(memory);

    !numeric_part.is_empty()
        && numeric_part.chars().all(|c| c.is_ascii_digit())
        && numeric_part.parse::<u64>().is_ok_and(|val| val > 0)
}

fn is_local_health_check_target(def: &ServiceDefinition) -> bool {
    if def.runtime != RuntimeType::Http {
        return true;
    }
    let host = def.reference.trim();
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
}

impl ServiceDefinition {
    fn push_issue(
        issues: &mut Vec<ValidationIssue>,
        field: impl Into<String>,
        reason: impl Into<String>,
    ) {
        issues.push(ValidationIssue {
            field: field.into(),
            reason: reason.into(),
        });
    }

    /// Build runtime [`crate::adapters::AdapterOptions`] from this service definition.
    #[must_use]
    pub fn adapter_options(&self) -> crate::adapters::AdapterOptions<'_> {
        crate::adapters::AdapterOptions {
            command: self.command.as_deref(),
            entrypoint: self.entrypoint.as_deref(),
            network_mode: self.network_mode.as_deref(),
            env: self.env.as_deref(),
            ports: self.ports.as_deref(),
            volumes: self.volumes.as_deref(),
            cpu: self.resources.cpu.as_deref(),
            memory: self.resources.memory.as_deref(),
            networks: &self.resources.networks,
            startup_timeout_seconds: self.lifecycle.startup_timeout_seconds,
            shutdown_timeout_seconds: self.lifecycle.shutdown_timeout_seconds,
        }
    }

    fn validate_oms_id_value(field: &str, oms_id: &str, issues: &mut Vec<ValidationIssue>) {
        if oms_id.trim().is_empty()
            || oms_id.trim() != oms_id
            || oms_id.chars().any(char::is_control)
        {
            Self::push_issue(
                issues,
                field,
                format!(
                    "Service '{field}' must be a non-empty string with no leading/trailing whitespace or control characters when specified"
                ),
            );
        } else if oms_id == crate::health::CONTROLLER_SERVICE_LABEL
            || oms_id == crate::health::CONTROLLER_SUBSYSTEM_LABEL
        {
            Self::push_issue(
                issues,
                field,
                format!(
                    "Service '{field}' value '{oms_id}' is reserved for service-controller self-echo filtering"
                ),
            );
        }
    }

    /// Return `true` iff `interfaces.oms.publish` explicitly declares `"ServiceStatus"` or `"SubsystemStatus"`.
    #[must_use]
    pub fn expects_oms_status(&self) -> bool {
        self.interfaces
            .as_ref()
            .and_then(|ifaces| ifaces.oms.as_ref())
            .is_some_and(|oms| {
                oms.publish
                    .iter()
                    .any(|msg| msg == "ServiceStatus" || msg == "SubsystemStatus")
            })
    }

    /// Return the effective Open Mission Systems (OMS) service identifier for opted-in services,
    /// resolving `interfaces.oms.service_id` first and falling back to top-level `oms_service_id`.
    #[must_use]
    pub fn effective_oms_service_id(&self) -> Option<&str> {
        if !self.expects_oms_status() {
            return None;
        }
        self.interfaces
            .as_ref()
            .and_then(|ifaces| ifaces.oms.as_ref())
            .and_then(|oms| oms.service_id.as_deref())
            .or(self.oms_service_id.as_deref())
    }

    /// Validate field-level and runtime-option compatibility constraints on a single definition,
    /// collecting all violations so operators see every invalid option at once.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidConfiguration`] containing all detected field violations.
    #[allow(clippy::too_many_lines)]
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut issues = Vec::new();

        if !crate::adapters::container::is_valid_service_id(&self.id) {
            Self::push_issue(
                &mut issues,
                "id",
                format!(
                    "Invalid service id '{}': must be non-empty ASCII alphanumeric, '-', or '_' and not start with '-'",
                    self.id
                ),
            );
        }

        let interface_oms_id = self
            .interfaces
            .as_ref()
            .and_then(|ifaces| ifaces.oms.as_ref())
            .and_then(|oms| oms.service_id.as_deref());
        let top_oms_id = self.oms_service_id.as_deref();

        if let Some(oms_id) = top_oms_id {
            Self::validate_oms_id_value("oms_service_id", oms_id, &mut issues);
        }
        if let Some(oms_id) = interface_oms_id {
            Self::validate_oms_id_value("interfaces.oms.service_id", oms_id, &mut issues);
        }
        if let (Some(iface_id), Some(top_id)) = (interface_oms_id, top_oms_id)
            && iface_id != top_id
        {
            Self::push_issue(
                &mut issues,
                "oms_service_id",
                format!(
                    "Conflicting OMS service identifiers: 'oms_service_id' ('{top_id}') does not match 'interfaces.oms.service_id' ('{iface_id}')"
                ),
            );
        }
        if self.expects_oms_status() {
            if interface_oms_id.is_none() && top_oms_id.is_none() {
                Self::push_issue(
                    &mut issues,
                    "interfaces.oms.service_id",
                    "Services declaring 'ServiceStatus' or 'SubsystemStatus' in 'interfaces.oms.publish' must configure 'interfaces.oms.service_id' or 'oms_service_id'",
                );
            }
        } else if top_oms_id.is_some() {
            Self::push_issue(
                &mut issues,
                "oms_service_id",
                "Top-level 'oms_service_id' requires 'ServiceStatus' or 'SubsystemStatus' in 'interfaces.oms.publish'",
            );
        }

        let trimmed_ref = self.reference.trim();
        if trimmed_ref.is_empty()
            || trimmed_ref.starts_with('-')
            || self.reference.chars().any(char::is_control)
        {
            Self::push_issue(
                &mut issues,
                "reference",
                "Service 'reference' must be non-empty, contain no control characters, and must not start with '-'",
            );
        }

        if let Some(ref cmd) = self.command {
            if cmd.is_empty() {
                Self::push_issue(
                    &mut issues,
                    "command",
                    "Service 'command' must not be empty when specified",
                );
            }
            for (idx, arg) in cmd.iter().enumerate() {
                if arg.contains('\0') {
                    Self::push_issue(
                        &mut issues,
                        format!("command[{idx}]"),
                        "Service 'command' argument must not contain NUL bytes",
                    );
                }
            }
        }

        if let Some(ref ep) = self.entrypoint {
            if ep.is_empty() || ep[0].trim().is_empty() {
                Self::push_issue(
                    &mut issues,
                    "entrypoint",
                    "Service 'entrypoint' must be a non-empty list with a non-empty executable",
                );
            }
            for (idx, arg) in ep.iter().enumerate() {
                if arg.contains('\0') {
                    Self::push_issue(
                        &mut issues,
                        format!("entrypoint[{idx}]"),
                        "Service 'entrypoint' argument must not contain NUL bytes",
                    );
                }
            }
        }

        let mut seen_deps = std::collections::HashSet::with_capacity(self.dependencies.len());
        for (idx, dep) in self.dependencies.iter().enumerate() {
            if !crate::adapters::container::is_valid_service_id(dep) {
                Self::push_issue(
                    &mut issues,
                    format!("dependencies[{idx}]"),
                    format!("Invalid dependency service id '{dep}'"),
                );
            }
            if !seen_deps.insert(dep.as_str()) {
                Self::push_issue(
                    &mut issues,
                    format!("dependencies[{idx}]"),
                    format!("Duplicate dependency '{dep}' in dependencies list"),
                );
            }
        }

        if let Some(ref envs) = self.env {
            for (idx, entry) in envs.iter().enumerate() {
                if !is_valid_env_assignment(entry) {
                    Self::push_issue(
                        &mut issues,
                        format!("env[{idx}]"),
                        format!(
                            "Invalid environment variable entry '{entry}': expected 'KEY=VALUE' with a valid non-empty key"
                        ),
                    );
                }
            }
        }

        if self.lifecycle.startup_timeout_seconds == 0 {
            Self::push_issue(
                &mut issues,
                "lifecycle.startup_timeout_seconds",
                "lifecycle.startup_timeout_seconds must be greater than 0",
            );
        }

        if self.lifecycle.shutdown_timeout_seconds == 0 {
            Self::push_issue(
                &mut issues,
                "lifecycle.shutdown_timeout_seconds",
                "lifecycle.shutdown_timeout_seconds must be greater than 0",
            );
        }

        match (self.health_check.port, self.health_check.path.as_deref()) {
            (None, None) => {
                if self.health_check.host.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "health_check.host",
                        "health_check.host requires 'port' and 'path' to be set",
                    );
                }
            }
            (Some(port), Some(path)) => {
                if let Some(ref host) = self.health_check.host
                    && !crate::adapters::http::is_valid_http_host_reference(host)
                {
                    Self::push_issue(
                        &mut issues,
                        "health_check.host",
                        format!(
                            "Invalid health_check.host '{host}': must be a valid host or IP without scheme or path"
                        ),
                    );
                }
                if port == 0 {
                    Self::push_issue(
                        &mut issues,
                        "health_check.port",
                        "health_check.port must be in 1..=65535",
                    );
                }
                if path.is_empty()
                    || !path.starts_with('/')
                    || path.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    Self::push_issue(
                        &mut issues,
                        "health_check.path",
                        "health_check.path must be a non-empty string starting with '/' without whitespace or control characters",
                    );
                }
            }
            (Some(_), None) | (None, Some(_)) => {
                Self::push_issue(
                    &mut issues,
                    "health_check",
                    "health_check requires both 'port' and 'path' to be set together",
                );
            }
        }

        if let Some(ref mode) = self.network_mode {
            let trimmed = mode.trim();
            if trimmed.is_empty() || trimmed.starts_with('-') {
                Self::push_issue(
                    &mut issues,
                    "network_mode",
                    format!("Invalid network_mode '{mode}'"),
                );
            }
        }

        if self.network_mode.is_some() && !self.resources.networks.is_empty() {
            Self::push_issue(
                &mut issues,
                "resources.networks",
                "Cannot specify both 'network_mode' and 'resources.networks'",
            );
        }

        if let Some(ref cpu) = self.resources.cpu
            && !is_valid_cpu_spec(cpu)
        {
            Self::push_issue(
                &mut issues,
                "resources.cpu",
                format!(
                    "Invalid resources.cpu '{cpu}': expected a decimal number of cores in 0.01..=1024.0"
                ),
            );
        }

        if let Some(ref memory) = self.resources.memory
            && !is_valid_memory_spec(memory)
        {
            Self::push_issue(
                &mut issues,
                "resources.memory",
                format!(
                    "Invalid resources.memory '{memory}': expected a positive integer bytes or positive integer with Ki, Mi, or Gi suffix"
                ),
            );
        }

        for (idx, net) in self.resources.networks.iter().enumerate() {
            let trimmed = net.trim();
            if trimmed.is_empty()
                || trimmed.starts_with('-')
                || trimmed.chars().any(char::is_whitespace)
            {
                Self::push_issue(
                    &mut issues,
                    format!("resources.networks[{idx}]"),
                    format!("Invalid network name '{net}' in resources.networks"),
                );
            }
        }

        match self.runtime {
            RuntimeType::Binary => {
                if self.entrypoint.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "entrypoint",
                        "'entrypoint' is not supported for 'binary' runtime",
                    );
                }
                if self.network_mode.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "network_mode",
                        "'network_mode' is not supported for 'binary' runtime",
                    );
                }
                if self.ports.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "ports",
                        "'ports' is not supported for 'binary' runtime",
                    );
                }
                if self.volumes.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "volumes",
                        "'volumes' is not supported for 'binary' runtime",
                    );
                }
                if self.resources.cpu.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "resources.cpu",
                        "'resources.cpu' is not supported for 'binary' runtime",
                    );
                }
                if self.resources.memory.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "resources.memory",
                        "'resources.memory' is not supported for 'binary' runtime",
                    );
                }
                if !self.resources.networks.is_empty() {
                    Self::push_issue(
                        &mut issues,
                        "resources.networks",
                        "'resources.networks' is not supported for 'binary' runtime",
                    );
                }
            }
            RuntimeType::Systemd => {
                let unit_name = crate::adapters::systemd::unit_name_for(&self.id, &self.reference);
                if !crate::adapters::systemd::is_valid_unit_name(&unit_name) {
                    Self::push_issue(
                        &mut issues,
                        "reference",
                        format!("Invalid systemd unit name '{unit_name}'"),
                    );
                }
                if self.network_mode.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "network_mode",
                        "'network_mode' is not supported for 'systemd' runtime",
                    );
                }
                if self.ports.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "ports",
                        "'ports' is not supported for 'systemd' runtime",
                    );
                }
                if self.volumes.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "volumes",
                        "'volumes' is not supported for 'systemd' runtime",
                    );
                }
                if !self.resources.networks.is_empty() {
                    Self::push_issue(
                        &mut issues,
                        "resources.networks",
                        "'resources.networks' is not supported for 'systemd' runtime",
                    );
                }
                if crate::adapters::systemd::is_predefined_service_unit(&self.reference) {
                    if self.command.is_some() {
                        Self::push_issue(
                            &mut issues,
                            "command",
                            "'command' is not supported for predefined systemd '.service' units",
                        );
                    }
                    if self.entrypoint.is_some() {
                        Self::push_issue(
                            &mut issues,
                            "entrypoint",
                            "'entrypoint' is not supported for predefined systemd '.service' units",
                        );
                    }
                    if self.env.is_some() {
                        Self::push_issue(
                            &mut issues,
                            "env",
                            "'env' is not supported for predefined systemd '.service' units",
                        );
                    }
                    if self.resources.cpu.is_some() {
                        Self::push_issue(
                            &mut issues,
                            "resources.cpu",
                            "'resources.cpu' is not supported for predefined systemd '.service' units",
                        );
                    }
                    if self.resources.memory.is_some() {
                        Self::push_issue(
                            &mut issues,
                            "resources.memory",
                            "'resources.memory' is not supported for predefined systemd '.service' units",
                        );
                    }
                }
            }
            RuntimeType::Container => {
                if let Some(ref vols) = self.volumes {
                    for (idx, vol) in vols.iter().enumerate() {
                        if !crate::adapters::container::is_safe_volume_mount(vol) {
                            Self::push_issue(
                                &mut issues,
                                format!("volumes[{idx}]"),
                                format!("Unsafe or invalid volume mount '{vol}'"),
                            );
                        }
                    }
                }
                if let Some(ref ports) = self.ports {
                    for (idx, port) in ports.iter().enumerate() {
                        if !crate::adapters::container::is_valid_port_mapping(port) {
                            Self::push_issue(
                                &mut issues,
                                format!("ports[{idx}]"),
                                format!("Invalid port mapping '{port}'"),
                            );
                        }
                    }
                }
            }
            RuntimeType::Http => {
                if !crate::adapters::http::is_valid_http_host_reference(&self.reference) {
                    Self::push_issue(
                        &mut issues,
                        "reference",
                        format!(
                            "Invalid HTTP target host reference '{}': must be a valid host or IP without scheme or path",
                            self.reference
                        ),
                    );
                }
                if self.health_check.port.is_none() || self.health_check.path.is_none() {
                    Self::push_issue(
                        &mut issues,
                        "health_check",
                        "'health_check' ('port' and 'path') is required for 'http' runtime",
                    );
                }
                if self.command.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "command",
                        "'command' is not supported for 'http' runtime",
                    );
                }
                if self.entrypoint.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "entrypoint",
                        "'entrypoint' is not supported for 'http' runtime",
                    );
                }
                if self.network_mode.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "network_mode",
                        "'network_mode' is not supported for 'http' runtime",
                    );
                }
                if self.env.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "env",
                        "'env' is not supported for 'http' runtime",
                    );
                }
                if self.ports.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "ports",
                        "'ports' is not supported for 'http' runtime",
                    );
                }
                if self.volumes.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "volumes",
                        "'volumes' is not supported for 'http' runtime",
                    );
                }
                if self.resources.cpu.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "resources.cpu",
                        "'resources.cpu' is not supported for 'http' runtime",
                    );
                }
                if self.resources.memory.is_some() {
                    Self::push_issue(
                        &mut issues,
                        "resources.memory",
                        "'resources.memory' is not supported for 'http' runtime",
                    );
                }
                if !self.resources.networks.is_empty() {
                    Self::push_issue(
                        &mut issues,
                        "resources.networks",
                        "'resources.networks' is not supported for 'http' runtime",
                    );
                }
            }
        }

        if !issues.is_empty() {
            let reason = issues
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ");
            return Err(ConfigError::InvalidConfiguration {
                path: self.source_path.clone(),
                service: (!self.id.is_empty()).then(|| self.id.clone()),
                reason,
                issues,
            });
        }

        Ok(())
    }

    /// Validate set-level uniqueness and target collision constraints across a slice of definitions.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidConfiguration`] if any individual definition is invalid.
    /// Returns [`ConfigError::DuplicateServiceId`] if two definitions share the same `id`.
    /// Returns [`ConfigError::DuplicateOmsServiceId`] if two definitions share the same effective OMS service identifier.
    /// Returns [`ConfigError::TargetCollision`] if two definitions collide on a systemd unit, host port, or readiness port.
    #[allow(clippy::too_many_lines)]
    pub fn validate_set(definitions: &[Self]) -> Result<(), ConfigError> {
        use std::collections::HashMap;

        let mut seen_ids: HashMap<&str, Option<&str>> = HashMap::with_capacity(definitions.len());
        let mut seen_oms_ids: HashMap<&str, (&str, Option<&str>)> =
            HashMap::with_capacity(definitions.len());
        let mut systemd_units: HashMap<String, (&str, Option<&str>)> = HashMap::new();
        let mut host_ports: HashMap<String, (&str, Option<&str>)> = HashMap::new();
        let mut health_ports: HashMap<u16, (&str, Option<&str>)> = HashMap::new();
        let mut remote_health_targets: HashMap<String, (&str, Option<&str>)> = HashMap::new();

        for def in definitions {
            def.validate()?;

            let def_path = def.source_path.as_deref();
            if let Some(&first_path) = seen_ids.get(def.id.as_str()) {
                return Err(ConfigError::DuplicateServiceId {
                    id: def.id.clone(),
                    first_path: first_path.map(ToString::to_string),
                    second_path: def.source_path.clone(),
                });
            }
            seen_ids.insert(def.id.as_str(), def_path);

            if let Some(effective_oms_id) = def.effective_oms_service_id() {
                if let Some(&(first_service, first_path)) = seen_oms_ids.get(effective_oms_id) {
                    return Err(ConfigError::DuplicateOmsServiceId {
                        oms_service_id: effective_oms_id.to_owned(),
                        first_service: first_service.to_owned(),
                        first_path: first_path.map(ToString::to_string),
                        second_service: def.id.clone(),
                        second_path: def.source_path.clone(),
                    });
                }
                seen_oms_ids.insert(effective_oms_id, (def.id.as_str(), def_path));
            }

            if def.runtime == RuntimeType::Systemd {
                let unit_name = crate::adapters::systemd::unit_name_for(&def.id, &def.reference);
                if let Some(&(existing_service, existing_path)) = systemd_units.get(&unit_name) {
                    return Err(ConfigError::TargetCollision {
                        first_service: existing_service.to_string(),
                        first_path: existing_path.map(ToString::to_string),
                        second_service: def.id.clone(),
                        second_path: def.source_path.clone(),
                        target: unit_name,
                    });
                }
                systemd_units.insert(unit_name, (def.id.as_str(), def_path));
            }

            if let Some(ref ports) = def.ports {
                for port_spec in ports {
                    if let Some(key) = host_port_key(port_spec) {
                        if let Some(&(existing_service, existing_path)) = host_ports.get(&key) {
                            return Err(ConfigError::TargetCollision {
                                first_service: existing_service.to_string(),
                                first_path: existing_path.map(ToString::to_string),
                                second_service: def.id.clone(),
                                second_path: def.source_path.clone(),
                                target: key,
                            });
                        }
                        if let Some(tcp_port) = key
                            .strip_prefix("host-port:")
                            .and_then(|s| s.strip_suffix("/tcp"))
                            .and_then(|p| p.parse::<u16>().ok())
                            && let Some(&(existing_service, existing_path)) =
                                health_ports.get(&tcp_port)
                            && existing_service != def.id
                        {
                            return Err(ConfigError::TargetCollision {
                                first_service: existing_service.to_string(),
                                first_path: existing_path.map(ToString::to_string),
                                second_service: def.id.clone(),
                                second_path: def.source_path.clone(),
                                target: key,
                            });
                        }
                        host_ports.insert(key, (def.id.as_str(), def_path));
                    }
                }
            }

            if let Some(hc_port) = def.health_check.port {
                if is_local_health_check_target(def) {
                    if let Some(&(existing_service, existing_path)) = health_ports.get(&hc_port) {
                        return Err(ConfigError::TargetCollision {
                            first_service: existing_service.to_string(),
                            first_path: existing_path.map(ToString::to_string),
                            second_service: def.id.clone(),
                            second_path: def.source_path.clone(),
                            target: format!("health_check.port:{hc_port}"),
                        });
                    }
                    let tcp_host_key = format!("host-port:{hc_port}/tcp");
                    if let Some(&(existing_service, existing_path)) = host_ports.get(&tcp_host_key)
                        && existing_service != def.id
                    {
                        return Err(ConfigError::TargetCollision {
                            first_service: existing_service.to_string(),
                            first_path: existing_path.map(ToString::to_string),
                            second_service: def.id.clone(),
                            second_path: def.source_path.clone(),
                            target: format!("health_check.port:{hc_port}"),
                        });
                    }
                    health_ports.insert(hc_port, (def.id.as_str(), def_path));
                } else {
                    let remote_key = format!(
                        "http://{}:{hc_port}",
                        def.reference.trim().to_ascii_lowercase()
                    );
                    if let Some(&(existing_service, existing_path)) =
                        remote_health_targets.get(&remote_key)
                    {
                        return Err(ConfigError::TargetCollision {
                            first_service: existing_service.to_string(),
                            first_path: existing_path.map(ToString::to_string),
                            second_service: def.id.clone(),
                            second_path: def.source_path.clone(),
                            target: remote_key,
                        });
                    }
                    remote_health_targets.insert(remote_key, (def.id.as_str(), def_path));
                }
            }
        }

        Ok(())
    }

    /// Validate that no service in `definitions` binds a host port or local `health_check.port` colliding with
    /// the controller's own operational HTTP `controller_health_port`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::TargetCollision`] if a service claims `controller_health_port`.
    pub fn validate_against_controller_port(
        definitions: &[Self],
        controller_health_port: u16,
    ) -> Result<(), ConfigError> {
        let controller_port_key = format!("host-port:{controller_health_port}/tcp");
        for def in definitions {
            if is_local_health_check_target(def)
                && def.health_check.port == Some(controller_health_port)
            {
                return Err(ConfigError::TargetCollision {
                    first_service: "service-controller".to_string(),
                    first_path: None,
                    second_service: def.id.clone(),
                    second_path: def.source_path.clone(),
                    target: format!("health_check.port:{controller_health_port}"),
                });
            }
            if let Some(ref ports) = def.ports {
                for port_spec in ports {
                    if host_port_key(port_spec).as_deref() == Some(controller_port_key.as_str()) {
                        return Err(ConfigError::TargetCollision {
                            first_service: "service-controller".to_string(),
                            first_path: None,
                            second_service: def.id.clone(),
                            second_path: def.source_path.clone(),
                            target: controller_port_key,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Load and parse a `service.yaml` configuration file.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::ReadFile`] if the file cannot be opened or is a symlink.
    /// Returns [`ConfigError::FileTooLarge`] if the file size exceeds 1 `MiB`.
    /// Returns [`ConfigError::ParseYaml`] if the YAML payload is malformed.
    /// Returns [`ConfigError::InvalidConfiguration`] if schema or runtime option validation fails.
    pub fn from_file<P: AsRef<Path>>(path: P) -> Result<Self, ConfigError> {
        let p = path.as_ref();
        let file_path = p.display().to_string();
        let meta = std::fs::symlink_metadata(p).map_err(|source| ConfigError::ReadFile {
            path: file_path.clone(),
            source,
        })?;

        if meta.file_type().is_symlink() {
            return Err(ConfigError::ReadFile {
                path: file_path,
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Symlinks are prohibited for service configuration files",
                ),
            });
        }

        if meta.len() > MAX_CONFIG_FILE_SIZE {
            return Err(ConfigError::FileTooLarge {
                path: file_path,
                limit: MAX_CONFIG_FILE_SIZE,
            });
        }

        let content = std::fs::read_to_string(p).map_err(|source| ConfigError::ReadFile {
            path: file_path.clone(),
            source,
        })?;
        let mut def = Self::from_yaml(&content).map_err(|err| match err {
            ConfigError::ParseYaml { source, .. } => ConfigError::ParseYaml {
                path: Some(file_path.clone()),
                source,
            },
            ConfigError::InvalidConfiguration {
                service,
                reason,
                issues,
                ..
            } => ConfigError::InvalidConfiguration {
                path: Some(file_path.clone()),
                service,
                reason,
                issues,
            },
            other => other,
        })?;
        def.source_path = Some(file_path);
        Ok(def)
    }

    /// Parse and validate a `service.yaml` payload from a YAML string.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::ParseYaml`] if the string is invalid YAML or contains unknown fields.
    /// Returns [`ConfigError::InvalidConfiguration`] if schema or runtime option validation fails.
    pub fn from_yaml(yaml: &str) -> Result<Self, ConfigError> {
        let def: Self = serde_saphyr::from_str(yaml).map_err(|source| ConfigError::ParseYaml {
            path: None,
            source: Box::new(source),
        })?;
        def.validate()?;
        Ok(def)
    }

    /// Load all `*.service.yaml` or `*.yaml` files in a directory recursively, skipping child symlinks
    /// while rejecting a symlink root path and failing fast on any invalid file or set collision.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the root path is a symlink, any YAML file fails to read/parse/validate,
    /// or the loaded set contains duplicate service IDs or runtime target collisions.
    pub fn load_directory<P: AsRef<Path>>(dir: P) -> Result<Vec<Self>, ConfigError> {
        let path = dir.as_ref();
        let meta = std::fs::symlink_metadata(path).map_err(|source| ConfigError::ReadFile {
            path: path.display().to_string(),
            source,
        })?;

        if meta.file_type().is_symlink() {
            return Err(ConfigError::ReadFile {
                path: path.display().to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Symlinks are prohibited for service configuration paths",
                ),
            });
        }

        if path.is_file() {
            let def = Self::from_file(path)?;
            Self::validate_set(std::slice::from_ref(&def))?;
            return Ok(vec![def]);
        }

        if !path.is_dir() {
            return Err(ConfigError::ReadFile {
                path: path.display().to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Configuration path must be a regular file or directory",
                ),
            });
        }

        let mut definitions = Vec::new();
        Self::load_directory_recursive(path, &mut definitions)?;

        Self::validate_set(&definitions)?;
        Ok(definitions)
    }

    fn load_directory_recursive(
        dir: &Path,
        definitions: &mut Vec<Self>,
    ) -> Result<(), ConfigError> {
        let entries = std::fs::read_dir(dir).map_err(|source| ConfigError::ReadFile {
            path: dir.display().to_string(),
            source,
        })?;

        let mut paths = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|source| ConfigError::ReadFile {
                path: dir.display().to_string(),
                source,
            })?;
            paths.push(entry.path());
        }
        paths.sort();

        for p in paths {
            let entry_meta =
                std::fs::symlink_metadata(&p).map_err(|source| ConfigError::ReadFile {
                    path: p.display().to_string(),
                    source,
                })?;

            if entry_meta.file_type().is_symlink() {
                continue;
            }

            if entry_meta.is_file() {
                let ext = p.extension().and_then(|s| s.to_str()).unwrap_or("");
                if ext == "yaml" || ext == "yml" {
                    definitions.push(Self::from_file(&p)?);
                }
            } else if entry_meta.is_dir() {
                Self::load_directory_recursive(&p, definitions)?;
            }
        }

        Ok(())
    }

    /// Resolve dependency startup order for a collection of service definitions using topological sorting.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::InvalidConfiguration`], [`ConfigError::DuplicateServiceId`], or
    /// [`ConfigError::TargetCollision`] if set admission validation fails.
    /// Returns [`ConfigError::MissingDependency`] if a service references a non-existent dependency.
    /// Returns [`ConfigError::CircularDependency`] if a cycle is detected.
    pub fn resolve_dependency_order(definitions: &[Self]) -> Result<Vec<Self>, ConfigError> {
        use std::collections::{HashMap, HashSet, VecDeque};

        Self::validate_set(definitions)?;

        let map: HashMap<&str, &Self> = definitions.iter().map(|d| (d.id.as_str(), d)).collect();

        // Verify all declared dependencies exist
        for def in definitions {
            for dep in &def.dependencies {
                if !map.contains_key(dep.as_str()) {
                    return Err(ConfigError::MissingDependency {
                        service: def.id.clone(),
                        dependency: dep.clone(),
                    });
                }
            }
        }

        // Compute in-degrees (number of unsatisfied dependencies for each service)
        let mut in_degree: HashMap<&str, usize> = HashMap::new();
        let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

        for def in definitions {
            in_degree.insert(def.id.as_str(), def.dependencies.len());
            for dep in &def.dependencies {
                dependents
                    .entry(dep.as_str())
                    .or_default()
                    .push(def.id.as_str());
            }
        }

        // Queue contains services with zero unsatisfied dependencies
        let mut queue: VecDeque<&str> = definitions
            .iter()
            .filter(|d| in_degree.get(d.id.as_str()) == Some(&0))
            .map(|d| d.id.as_str())
            .collect();

        let mut ordered = Vec::with_capacity(definitions.len());
        let mut visited = HashSet::new();

        while let Some(id) = queue.pop_front() {
            if visited.insert(id) {
                if let Some(&def) = map.get(id) {
                    ordered.push(def.clone());
                }

                if let Some(deps) = dependents.get(id) {
                    for &dep_id in deps {
                        if let Some(deg) = in_degree.get_mut(dep_id) {
                            *deg = deg.saturating_sub(1);
                            if *deg == 0 {
                                queue.push_back(dep_id);
                            }
                        }
                    }
                }
            }
        }

        if ordered.len() != definitions.len() {
            let unvisited = definitions
                .iter()
                .find(|d| !visited.contains(d.id.as_str()))
                .map_or_else(|| "unknown".to_string(), |d| d.id.clone());

            return Err(ConfigError::CircularDependency { service: unvisited });
        }

        Ok(ordered)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_yaml_definition() {
        let yaml = r"
id: rf-fm-demod
runtime: binary
reference: /opt/bin/rf-fm-demod
dependencies:
  - sleet
lifecycle:
  desired_state: running
  restart_policy: on-failure
  startup_timeout_seconds: 15
health_check:
  port: 8080
  path: /health
";

        let def = ServiceDefinition::from_yaml(yaml).expect("valid yaml should parse");
        assert_eq!(def.id, "rf-fm-demod");
        assert_eq!(def.runtime, RuntimeType::Binary);
        assert_eq!(def.dependencies, vec!["sleet"]);
        assert_eq!(def.lifecycle.desired_state, DesiredState::Running);
        assert_eq!(def.lifecycle.restart_policy, RestartPolicy::OnFailure);
        assert_eq!(def.lifecycle.startup_timeout_seconds, 15);
        assert_eq!(def.lifecycle.shutdown_timeout_seconds, 10);
        assert_eq!(def.health_check.port, Some(8080));
    }

    #[test]
    fn parses_systemd_runtime_definition() {
        let yaml = r"
id: sleet
runtime: systemd
reference: sleet.service
dependencies: []
";

        let def = ServiceDefinition::from_yaml(yaml).expect("systemd yaml should parse");
        assert_eq!(def.id, "sleet");
        assert_eq!(def.runtime, RuntimeType::Systemd);
        assert_eq!(def.reference, "sleet.service");
    }

    #[test]
    fn parses_full_ams_gra_definition() {
        let yaml = r#"
id: rf-fm-demod
service_type: ams-gra-service
version: v2026.06.01
runtime: container
reference: registry.gitlab.com/open-arsenal/ams-gra/hello-world-sk/skills/rf-fm-demod:v2026.06.01
identity:
  system_name: supercell
  subsystem_name: supercell.subsystem.rf-fm-demod
interfaces:
  oms:
    protocol: owp
    service_id: rf-fm-demod
    publish:
      - SignalReport
      - ServiceStatus
    subscribe:
      - PositionReport
  mel:
    type: rf
    library: /opt/ams/lib/librf_mel.so
evidence:
  compliance_doc: docs/compliance/ams-mpu-compliance.md
  contracts_doc: docs/contracts.md
dependencies:
  - sleet
lifecycle:
  desired_state: running
  restart_policy: on-failure
  startup_timeout_seconds: 30
  shutdown_timeout_seconds: 10
resources:
  cpu: "1"
  memory: "512Mi"
  networks:
    - asb
    - abb
"#;

        let def = ServiceDefinition::from_yaml(yaml).expect("full AMS GRA definition should parse");
        assert_eq!(def.id, "rf-fm-demod");
        assert_eq!(def.service_type, Some("ams-gra-service".to_string()));
        assert_eq!(def.version, Some("v2026.06.01".to_string()));

        let identity = def.identity.expect("identity present");
        assert_eq!(identity.system_name, Some("supercell".to_string()));
        assert_eq!(
            identity.subsystem_name,
            Some("supercell.subsystem.rf-fm-demod".to_string())
        );

        let interfaces = def.interfaces.expect("interfaces present");
        let oms = interfaces.oms.expect("oms config present");
        assert_eq!(oms.protocol, Some("owp".to_string()));
        assert_eq!(oms.publish, vec!["SignalReport", "ServiceStatus"]);

        let mel = interfaces.mel.expect("mel config present");
        assert_eq!(mel.mel_type, Some("rf".to_string()));
        assert_eq!(mel.library, Some("/opt/ams/lib/librf_mel.so".to_string()));

        let evidence = def.evidence.expect("evidence present");
        assert_eq!(
            evidence.compliance_doc,
            Some("docs/compliance/ams-mpu-compliance.md".to_string())
        );

        assert_eq!(def.lifecycle.shutdown_timeout_seconds, 10);
        assert_eq!(def.resources.networks, vec!["asb", "abb"]);
    }

    #[test]
    fn resolves_dependency_order_topologically() {
        let yaml_sleet = r"
id: sleet
runtime: binary
reference: /opt/bin/sleet
";
        let yaml_skill = r"
id: rf-fm-demod
runtime: binary
reference: /opt/bin/rf-fm-demod
dependencies:
  - sleet
";
        let yaml_viz = r"
id: graupel
runtime: binary
reference: /opt/bin/graupel
dependencies:
  - rf-fm-demod
";

        let def_sleet = ServiceDefinition::from_yaml(yaml_sleet).unwrap();
        let def_skill = ServiceDefinition::from_yaml(yaml_skill).unwrap();
        let def_viz = ServiceDefinition::from_yaml(yaml_viz).unwrap();

        // Pass in reverse order to verify topological sorting
        let input = vec![def_viz, def_skill, def_sleet];
        let ordered = ServiceDefinition::resolve_dependency_order(&input).unwrap();

        let ids: Vec<&str> = ordered.iter().map(|d| d.id.as_str()).collect();
        assert_eq!(ids, vec!["sleet", "rf-fm-demod", "graupel"]);
    }

    #[test]
    fn detects_missing_dependency_error() {
        let yaml = r"
id: rf-fm-demod
runtime: binary
reference: /opt/bin/rf-fm-demod
dependencies:
  - non-existent-service
";

        let def = ServiceDefinition::from_yaml(yaml).unwrap();
        let res = ServiceDefinition::resolve_dependency_order(&[def]);
        match res {
            Err(ConfigError::MissingDependency {
                service,
                dependency,
            }) => {
                assert_eq!(service, "rf-fm-demod");
                assert_eq!(dependency, "non-existent-service");
            }
            _ => panic!("Expected MissingDependency error"),
        }
    }

    #[test]
    fn detects_circular_dependency_error() {
        let yaml_a = r"
id: service-a
runtime: binary
reference: /bin/a
dependencies:
  - service-b
";
        let yaml_b = r"
id: service-b
runtime: binary
reference: /bin/b
dependencies:
  - service-a
";

        let def_a = ServiceDefinition::from_yaml(yaml_a).unwrap();
        let def_b = ServiceDefinition::from_yaml(yaml_b).unwrap();

        let res = ServiceDefinition::resolve_dependency_order(&[def_a, def_b]);
        assert!(matches!(res, Err(ConfigError::CircularDependency { .. })));
    }

    #[test]
    fn fails_on_missing_config_file() {
        let res = ServiceDefinition::from_file("/nonexistent/file/path/service.yaml");
        assert!(matches!(res, Err(ConfigError::ReadFile { .. })));
    }

    #[test]
    fn fails_on_file_too_large() {
        let temp = tempfile::tempdir().unwrap();
        let large_file = temp.path().join("large_service.yaml");
        let large_content = "a".repeat(1_048_577); // 1 MiB + 1 byte
        std::fs::write(&large_file, large_content).unwrap();

        let res = ServiceDefinition::from_file(&large_file);
        assert!(matches!(res, Err(ConfigError::FileTooLarge { .. })));
    }

    #[test]
    fn fails_on_invalid_runtime_type() {
        let yaml = r"
id: bad-runtime
runtime: unsupported-engine
reference: /bin/app
";
        let res = ServiceDefinition::from_yaml(yaml);
        assert!(matches!(res, Err(ConfigError::ParseYaml { .. })));
    }

    #[test]
    fn fails_on_invalid_port_type() {
        let yaml = r"
id: bad-port
runtime: binary
reference: /bin/app
health_check:
  port: invalid-port-number
";
        let res = ServiceDefinition::from_yaml(yaml);
        assert!(matches!(res, Err(ConfigError::ParseYaml { .. })));
    }

    #[test]
    fn detects_self_referencing_dependency() {
        let yaml = r"
id: self-dep
runtime: binary
reference: /bin/app
dependencies:
  - self-dep
";
        let def = ServiceDefinition::from_yaml(yaml).unwrap();
        let res = ServiceDefinition::resolve_dependency_order(&[def]);
        assert!(matches!(res, Err(ConfigError::CircularDependency { .. })));
    }

    #[test]
    fn detects_transitive_dependency_cycle() {
        let yaml_a = r"
id: node-a
runtime: binary
reference: /bin/a
dependencies:
  - node-b
";
        let yaml_b = r"
id: node-b
runtime: binary
reference: /bin/b
dependencies:
  - node-c
";
        let yaml_c = r"
id: node-c
runtime: binary
reference: /bin/c
dependencies:
  - node-a
";
        let def_a = ServiceDefinition::from_yaml(yaml_a).unwrap();
        let def_b = ServiceDefinition::from_yaml(yaml_b).unwrap();
        let def_c = ServiceDefinition::from_yaml(yaml_c).unwrap();

        let res = ServiceDefinition::resolve_dependency_order(&[def_a, def_b, def_c]);
        assert!(matches!(res, Err(ConfigError::CircularDependency { .. })));
    }

    #[test]
    fn fails_on_malformed_yaml() {
        let yaml = "id: [broken yaml";
        assert!(ServiceDefinition::from_yaml(yaml).is_err());
    }

    #[test]
    fn rejects_symlink_config_file() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("service.yaml");
        let symlink = temp.path().join("link.yaml");

        std::fs::write(&target, "id: test\nruntime: binary\nreference: test").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, &symlink).unwrap();

        #[cfg(unix)]
        {
            let res = ServiceDefinition::from_file(&symlink);
            assert!(res.is_err());

            let dir_res = ServiceDefinition::load_directory(&symlink);
            assert!(matches!(dir_res, Err(ConfigError::ReadFile { .. })));
        }
    }

    #[test]
    fn load_directory_fails_when_any_yaml_file_is_malformed_and_names_file() {
        let temp = tempfile::tempdir().unwrap();
        let valid_file = temp.path().join("01-valid.service.yaml");
        let malformed_file = temp.path().join("02-malformed.service.yaml");

        std::fs::write(
            &valid_file,
            "id: valid-svc\nruntime: binary\nreference: /bin/true\n",
        )
        .unwrap();
        std::fs::write(&malformed_file, "id: [unclosed\n").unwrap();

        let err = ServiceDefinition::load_directory(temp.path())
            .expect_err("directory with malformed yaml must fail admission");
        let msg = err.to_string();
        assert!(
            msg.contains("02-malformed.service.yaml"),
            "error message '{msg}' should name offending file"
        );
    }

    #[test]
    fn rejects_unknown_yaml_fields_at_root_and_nested_levels() {
        let unknown_cases = [
            "id: svc\nruntime: binary\nreference: /bin/app\nunknown_root: true\n",
            "id: svc\nruntime: binary\nreference: /bin/app\nidentity:\n  unknown_id: x\n",
            "id: svc\nruntime: binary\nreference: /bin/app\ninterfaces:\n  unknown_iface: {}\n",
            "id: svc\nruntime: binary\nreference: /bin/app\ninterfaces:\n  oms:\n    unknown_oms: x\n",
            "id: svc\nruntime: binary\nreference: /bin/app\ninterfaces:\n  mel:\n    unknown_mel: x\n",
            "id: svc\nruntime: binary\nreference: /bin/app\nevidence:\n  unknown_doc: x\n",
            "id: svc\nruntime: binary\nreference: /bin/app\nlifecycle:\n  unknown_policy: x\n",
            "id: svc\nruntime: container\nreference: app:latest\nresources:\n  unknown_res: x\n",
            "id: svc\nruntime: binary\nreference: /bin/app\nhealth_check:\n  port: 8080\n  path: /health\n  unknown_hc: x\n",
        ];

        for yaml in unknown_cases {
            let res = ServiceDefinition::from_yaml(yaml);
            assert!(
                matches!(res, Err(ConfigError::ParseYaml { .. })),
                "YAML with unknown field should fail: {yaml}"
            );
        }
    }

    #[test]
    fn rejects_invalid_lifecycle_states_policies_and_zero_timeouts() {
        let bad_desired =
            "id: svc\nruntime: binary\nreference: /bin/app\nlifecycle:\n  desired_state: paused\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(bad_desired),
            Err(ConfigError::ParseYaml { .. })
        ));

        let bad_policy = "id: svc\nruntime: binary\nreference: /bin/app\nlifecycle:\n  restart_policy: sometimes\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(bad_policy),
            Err(ConfigError::ParseYaml { .. })
        ));

        let zero_startup = "id: svc\nruntime: binary\nreference: /bin/app\nlifecycle:\n  startup_timeout_seconds: 0\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(zero_startup),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let zero_shutdown = "id: svc\nruntime: binary\nreference: /bin/app\nlifecycle:\n  shutdown_timeout_seconds: 0\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(zero_shutdown),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let empty_command = "id: svc\nruntime: binary\nreference: /bin/app\ncommand: []\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(empty_command),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let long_id = format!(
            "id: {}\nruntime: binary\nreference: /bin/app\n",
            "a".repeat(65)
        );
        assert!(matches!(
            ServiceDefinition::from_yaml(&long_id),
            Err(ConfigError::InvalidConfiguration { .. })
        ));
    }

    #[test]
    fn rejects_partial_or_invalid_health_check_definitions() {
        let port_only =
            "id: svc\nruntime: binary\nreference: /bin/app\nhealth_check:\n  port: 8080\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(port_only),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let path_only =
            "id: svc\nruntime: binary\nreference: /bin/app\nhealth_check:\n  path: /health\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(path_only),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let zero_port = "id: svc\nruntime: binary\nreference: /bin/app\nhealth_check:\n  port: 0\n  path: /health\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(zero_port),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let relative_path = "id: svc\nruntime: binary\nreference: /bin/app\nhealth_check:\n  port: 8080\n  path: health\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(relative_path),
            Err(ConfigError::InvalidConfiguration { .. })
        ));
    }

    #[test]
    fn validates_cpu_memory_and_network_exclusivity() {
        let valid_container = r#"
id: svc
runtime: container
reference: alpine:latest
resources:
  cpu: "0.5"
  memory: "512Mi"
  networks:
    - asb
"#;
        assert!(ServiceDefinition::from_yaml(valid_container).is_ok());

        for bad_cpu in ["0", "0.0", "0.001", "2048", "-1", "abc", ".5", "1."] {
            let yaml = format!(
                "id: svc\nruntime: container\nreference: alpine:latest\nresources:\n  cpu: \"{bad_cpu}\"\n"
            );
            assert!(
                matches!(
                    ServiceDefinition::from_yaml(&yaml),
                    Err(ConfigError::InvalidConfiguration { .. })
                ),
                "CPU '{bad_cpu}' should be rejected"
            );
        }

        for bad_mem in ["0", "0Mi", "-512Mi", "512MB", "abc", ""] {
            let yaml = format!(
                "id: svc\nruntime: container\nreference: alpine:latest\nresources:\n  memory: \"{bad_mem}\"\n"
            );
            assert!(
                matches!(
                    ServiceDefinition::from_yaml(&yaml),
                    Err(ConfigError::InvalidConfiguration { .. })
                ),
                "Memory '{bad_mem}' should be rejected"
            );
        }

        let mutually_exclusive_net = r"
id: svc
runtime: container
reference: alpine:latest
network_mode: host
resources:
  networks:
    - asb
";
        assert!(matches!(
            ServiceDefinition::from_yaml(mutually_exclusive_net),
            Err(ConfigError::InvalidConfiguration { .. })
        ));
    }

    #[test]
    fn rejects_duplicate_service_ids_and_systemd_unit_target_collisions() {
        let def1 =
            ServiceDefinition::from_yaml("id: dup\nruntime: binary\nreference: /bin/a\n").unwrap();
        let def2 =
            ServiceDefinition::from_yaml("id: dup\nruntime: binary\nreference: /bin/b\n").unwrap();
        let dup_res = ServiceDefinition::resolve_dependency_order(&[def1, def2]);
        assert!(matches!(
            dup_res,
            Err(ConfigError::DuplicateServiceId { ref id, .. }) if id == "dup"
        ));

        let unit1 = ServiceDefinition::from_yaml(
            "id: svc-a\nruntime: systemd\nreference: shared.service\n",
        )
        .unwrap();
        let unit2 = ServiceDefinition::from_yaml(
            "id: svc-b\nruntime: systemd\nreference: shared.service\n",
        )
        .unwrap();
        let collision_res = ServiceDefinition::resolve_dependency_order(&[unit1, unit2]);
        assert!(matches!(
            collision_res,
            Err(ConfigError::TargetCollision { ref target, .. }) if target == "shared.service"
        ));

        let port1 = ServiceDefinition::from_yaml(
            "id: port-a\nruntime: container\nreference: alpine:latest\nports:\n  - \"21500:80\"\n",
        )
        .unwrap();
        let port2 = ServiceDefinition::from_yaml(
            "id: port-b\nruntime: container\nreference: alpine:latest\nports:\n  - \"21500:8080\"\n",
        )
        .unwrap();
        assert!(matches!(
            ServiceDefinition::resolve_dependency_order(&[port1, port2]),
            Err(ConfigError::TargetCollision { .. })
        ));

        let hc1 = ServiceDefinition::from_yaml(
            "id: hc-a\nruntime: binary\nreference: /bin/a\nhealth_check:\n  port: 8080\n  path: /health\n",
        )
        .unwrap();
        let hc2 = ServiceDefinition::from_yaml(
            "id: hc-b\nruntime: binary\nreference: /bin/b\nhealth_check:\n  port: 8080\n  path: /ready\n",
        )
        .unwrap();
        assert!(matches!(
            ServiceDefinition::resolve_dependency_order(&[hc1, hc2]),
            Err(ConfigError::TargetCollision { .. })
        ));

        let cross_port = ServiceDefinition::from_yaml(
            "id: container-svc\nruntime: container\nreference: alpine:latest\nports:\n  - \"21600:80\"\n",
        )
        .unwrap();
        let cross_hc = ServiceDefinition::from_yaml(
            "id: bin-svc\nruntime: binary\nreference: /bin/b\nhealth_check:\n  port: 21600\n  path: /health\n",
        )
        .unwrap();
        assert!(matches!(
            ServiceDefinition::resolve_dependency_order(&[cross_port, cross_hc]),
            Err(ConfigError::TargetCollision { .. })
        ));

        let same_svc_port_and_hc = ServiceDefinition::from_yaml(
            "id: self-hc\nruntime: container\nreference: alpine:latest\nports:\n  - \"21601:8080\"\nhealth_check:\n  port: 21601\n  path: /health\n",
        )
        .unwrap();
        assert!(ServiceDefinition::resolve_dependency_order(&[same_svc_port_and_hc]).is_ok());
    }

    #[test]
    fn rejects_incompatible_runtime_options_at_admission() {
        let binary_cases = [
            "id: s\nruntime: binary\nreference: /bin/app\nentrypoint:\n  - /bin/sh\n",
            "id: s\nruntime: binary\nreference: /bin/app\nnetwork_mode: host\n",
            "id: s\nruntime: binary\nreference: /bin/app\nports:\n  - \"8080:80\"\n",
            "id: s\nruntime: binary\nreference: /bin/app\nvolumes:\n  - /opt/data:/data\n",
            "id: s\nruntime: binary\nreference: /bin/app\nresources:\n  cpu: \"1\"\n",
            "id: s\nruntime: binary\nreference: /bin/app\nresources:\n  memory: \"128Mi\"\n",
            "id: s\nruntime: binary\nreference: /bin/app\nresources:\n  networks:\n    - asb\n",
        ];
        for yaml in binary_cases {
            assert!(
                matches!(
                    ServiceDefinition::from_yaml(yaml),
                    Err(ConfigError::InvalidConfiguration { .. })
                ),
                "Binary definition should fail admission: {yaml}"
            );
        }

        // Transient systemd unit allows command, entrypoint, env, cpu, memory
        let valid_transient_systemd = r#"
id: s
runtime: systemd
reference: /usr/bin/sleep
command:
  - "10"
env:
  - FOO=bar
resources:
  cpu: "0.5"
  memory: "256Mi"
"#;
        assert!(ServiceDefinition::from_yaml(valid_transient_systemd).is_ok());

        let invalid_systemd_cases = [
            "id: s\nruntime: systemd\nreference: /usr/bin/sleep\nnetwork_mode: host\n",
            "id: s\nruntime: systemd\nreference: /usr/bin/sleep\nports:\n  - \"8080:80\"\n",
            "id: s\nruntime: systemd\nreference: /usr/bin/sleep\nvolumes:\n  - /opt/data:/data\n",
            "id: s\nruntime: systemd\nreference: /usr/bin/sleep\nresources:\n  networks:\n    - asb\n",
            "id: s\nruntime: systemd\nreference: existing.service\ncommand:\n  - \"--flag\"\n",
            "id: s\nruntime: systemd\nreference: existing.service\nentrypoint:\n  - /bin/app\n",
            "id: s\nruntime: systemd\nreference: existing.service\nenv:\n  - A=B\n",
            "id: s\nruntime: systemd\nreference: existing.service\nresources:\n  cpu: \"1\"\n",
            "id: s\nruntime: systemd\nreference: existing.service\nresources:\n  memory: \"128Mi\"\n",
        ];
        for yaml in invalid_systemd_cases {
            assert!(
                matches!(
                    ServiceDefinition::from_yaml(yaml),
                    Err(ConfigError::InvalidConfiguration { .. })
                ),
                "Systemd definition should fail admission: {yaml}"
            );
        }

        // Container unsafe volume and invalid port mapping
        let unsafe_container_vol = "id: s\nruntime: container\nreference: alpine:latest\nvolumes:\n  - /etc/shadow:/etc/shadow\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(unsafe_container_vol),
            Err(ConfigError::InvalidConfiguration { .. })
        ));

        let invalid_container_port =
            "id: s\nruntime: container\nreference: alpine:latest\nports:\n  - \"8080\"\n";
        assert!(matches!(
            ServiceDefinition::from_yaml(invalid_container_port),
            Err(ConfigError::InvalidConfiguration { .. })
        ));
    }

    #[test]
    fn collects_multiple_field_violations_and_tracks_collision_file_paths() {
        let multi_invalid = r#"
id: bad-binary
runtime: binary
reference: /bin/app
entrypoint:
  - /bin/sh
volumes:
  - /opt/data:/data
resources:
  cpu: "0"
health_check:
  port: 8080
"#;
        let err = ServiceDefinition::from_yaml(multi_invalid)
            .expect_err("multiple invalid options should fail");
        match err {
            ConfigError::InvalidConfiguration { ref issues, .. } => {
                let fields: Vec<&str> = issues.iter().map(|i| i.field.as_str()).collect();
                assert!(fields.contains(&"health_check"));
                assert!(fields.contains(&"resources.cpu"));
                assert!(fields.contains(&"entrypoint"));
                assert!(fields.contains(&"volumes"));
            }
            other => panic!("Expected InvalidConfiguration, got {other:?}"),
        }
        err.log_error();

        let temp = tempfile::tempdir().unwrap();
        let f1 = temp.path().join("01-first.yaml");
        let f2 = temp.path().join("02-second.yaml");
        std::fs::write(&f1, "id: dup-svc\nruntime: binary\nreference: /bin/a\n").unwrap();
        std::fs::write(&f2, "id: dup-svc\nruntime: binary\nreference: /bin/b\n").unwrap();

        let dup_err = ServiceDefinition::load_directory(temp.path())
            .expect_err("duplicate service id across files must fail");
        let dup_msg = dup_err.to_string();
        assert!(dup_msg.contains("01-first.yaml"));
        assert!(dup_msg.contains("02-second.yaml"));
        dup_err.log_error();

        let def_colliding = ServiceDefinition::from_yaml(
            "id: hc-collide\nruntime: binary\nreference: /bin/app\nhealth_check:\n  port: 21324\n  path: /health\n",
        )
        .unwrap();
        let port_err = ServiceDefinition::validate_against_controller_port(&[def_colliding], 21324)
            .expect_err("service colliding with controller health port must fail");
        port_err.log_error();
        assert!(matches!(port_err, ConfigError::TargetCollision { .. }));

        let http_host_a = ServiceDefinition::from_yaml(
            "id: http-a\nruntime: http\nreference: sleet\nhealth_check:\n  port: 21324\n  path: /health\n",
        )
        .unwrap();
        let http_host_b = ServiceDefinition::from_yaml(
            "id: http-b\nruntime: http\nreference: couloir\nhealth_check:\n  port: 21324\n  path: /health\n",
        )
        .unwrap();
        let http_host_a_dup = ServiceDefinition::from_yaml(
            "id: http-a-dup\nruntime: http\nreference: SLEET\nhealth_check:\n  port: 21324\n  path: /ready\n",
        )
        .unwrap();
        assert!(
            ServiceDefinition::validate_against_controller_port(
                &[http_host_a.clone(), http_host_b.clone()],
                21324
            )
            .is_ok()
        );
        assert!(
            ServiceDefinition::resolve_dependency_order(&[http_host_a.clone(), http_host_b])
                .is_ok()
        );
        assert!(matches!(
            ServiceDefinition::resolve_dependency_order(&[http_host_a, http_host_a_dup]),
            Err(ConfigError::TargetCollision { .. })
        ));
    }

    #[test]
    fn all_bundled_examples_pass_strict_admission() {
        for dir in [
            "examples/binary",
            "examples/container",
            "examples/systemd",
            "examples/http",
        ] {
            let defs = ServiceDefinition::load_directory(dir)
                .unwrap_or_else(|e| panic!("{dir} should load cleanly: {e}"));
            assert!(
                !defs.is_empty(),
                "{dir} should contain at least one manifest"
            );
            ServiceDefinition::resolve_dependency_order(&defs)
                .unwrap_or_else(|e| panic!("{dir} dependency graph should resolve: {e}"));
        }
    }

    #[test]
    fn parses_and_validates_explicit_oms_opt_in() {
        // Opted-in via interfaces.oms.service_id + ServiceStatus
        let with_iface_id = ServiceDefinition::from_yaml(
            "id: rf-fm-demod-skill\nruntime: http\nreference: rf-fm-demod\nhealth_check:\n  port: 8080\n  path: /health\ninterfaces:\n  oms:\n    service_id: rf-fm-demod\n    publish:\n      - ServiceStatus\n",
        )
        .unwrap();
        assert!(with_iface_id.expects_oms_status());
        assert_eq!(
            with_iface_id.effective_oms_service_id(),
            Some("rf-fm-demod")
        );

        // Opted-in via top-level oms_service_id fallback + SubsystemStatus
        let with_top_alias = ServiceDefinition::from_yaml(
            "id: ir-skill\noms_service_id: ir-search-and-track\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    publish:\n      - SubsystemStatus\n",
        )
        .unwrap();
        assert!(with_top_alias.expects_oms_status());
        assert_eq!(
            with_top_alias.effective_oms_service_id(),
            Some("ir-search-and-track")
        );

        // Both set to the same value is accepted
        let matching_both = ServiceDefinition::from_yaml(
            "id: rf-skill\noms_service_id: rf-fm-demod\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    service_id: rf-fm-demod\n    publish:\n      - ServiceStatus\n",
        )
        .unwrap();
        assert_eq!(
            matching_both.effective_oms_service_id(),
            Some("rf-fm-demod")
        );

        // Runtime-only service without ServiceStatus/SubsystemStatus returns None
        let runtime_only = ServiceDefinition::from_yaml(
            "id: rf-fm-demod\nruntime: binary\nreference: /bin/true\n",
        )
        .unwrap();
        assert!(!runtime_only.expects_oms_status());
        assert_eq!(runtime_only.effective_oms_service_id(), None);

        // (a) Opted-in without either interfaces.oms.service_id or oms_service_id fails fast
        let missing_id = ServiceDefinition::from_yaml(
            "id: missing-oms-id\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    publish:\n      - ServiceStatus\n",
        )
        .expect_err("opted-in service without explicit OMS service_id must fail");
        assert!(matches!(
            missing_id,
            ConfigError::InvalidConfiguration { ref issues, .. }
                if issues.iter().any(|issue| issue.field == "interfaces.oms.service_id")
        ));

        // (b) Conflicting interfaces.oms.service_id and oms_service_id fails fast
        let conflicting = ServiceDefinition::from_yaml(
            "id: conflict\noms_service_id: alias-a\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    service_id: alias-b\n    publish:\n      - ServiceStatus\n",
        )
        .expect_err("conflicting OMS service IDs must fail");
        assert!(matches!(
            conflicting,
            ConfigError::InvalidConfiguration { ref issues, .. }
                if issues.iter().any(|issue| issue.field == "oms_service_id")
        ));

        // (c) Whitespace, control, or reserved labels fail on both oms_service_id and interfaces.oms.service_id
        for bad_oms_id in [
            "   ",
            " rf-fm-demod",
            "rf-fm-demod ",
            "service-controller",
            "masi-service-controller",
        ] {
            let yaml_top = format!(
                "id: bad-top\noms_service_id: \"{bad_oms_id}\"\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    publish:\n      - ServiceStatus\n"
            );
            let err_top = ServiceDefinition::from_yaml(&yaml_top)
                .expect_err("invalid oms_service_id must fail validation");
            assert!(
                matches!(
                    err_top,
                    ConfigError::InvalidConfiguration { ref issues, .. }
                        if issues.iter().any(|issue| issue.field == "oms_service_id")
                ),
                "Expected oms_service_id validation issue for '{bad_oms_id}', got {err_top:?}"
            );

            let yaml_iface = format!(
                "id: bad-iface\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    service_id: \"{bad_oms_id}\"\n    publish:\n      - ServiceStatus\n"
            );
            let err_iface = ServiceDefinition::from_yaml(&yaml_iface)
                .expect_err("invalid interfaces.oms.service_id must fail validation");
            assert!(
                matches!(
                    err_iface,
                    ConfigError::InvalidConfiguration { ref issues, .. }
                        if issues.iter().any(|issue| issue.field == "interfaces.oms.service_id")
                ),
                "Expected interfaces.oms.service_id validation issue for '{bad_oms_id}', got {err_iface:?}"
            );
        }

        // (d) Top-level oms_service_id without ServiceStatus/SubsystemStatus in publish fails fast
        let unopted_alias = ServiceDefinition::from_yaml(
            "id: unopted\noms_service_id: orphan-alias\nruntime: binary\nreference: /bin/true\n",
        )
        .expect_err("top-level oms_service_id without status publication must fail");
        assert!(matches!(
            unopted_alias,
            ConfigError::InvalidConfiguration { ref issues, .. }
                if issues.iter().any(|issue| issue.field == "oms_service_id")
        ));
    }

    #[test]
    fn validates_duplicate_oms_service_ids_only_for_opted_in_services() {
        let svc_a = ServiceDefinition::from_yaml(
            "id: svc-a\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    service_id: shared-oms\n    publish:\n      - ServiceStatus\n",
        )
        .unwrap();
        let svc_b = ServiceDefinition::from_yaml(
            "id: svc-b\noms_service_id: shared-oms\nruntime: binary\nreference: /bin/true\ninterfaces:\n  oms:\n    publish:\n      - SubsystemStatus\n",
        )
        .unwrap();
        let dup_explicit = ServiceDefinition::validate_set(&[svc_a.clone(), svc_b])
            .expect_err("duplicate opted-in OMS service_id must fail validate_set");
        assert!(matches!(
            dup_explicit,
            ConfigError::DuplicateOmsServiceId {
                ref oms_service_id,
                ..
            } if oms_service_id == "shared-oms"
        ));
        dup_explicit.log_error();

        let runtime_same_name =
            ServiceDefinition::from_yaml("id: shared-oms\nruntime: binary\nreference: /bin/true\n")
                .unwrap();
        assert!(ServiceDefinition::validate_set(&[svc_a, runtime_same_name]).is_ok());
    }
}
