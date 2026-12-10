//! Fault state enums and internal health state models.

use serde::{Deserialize, Serialize};

/// Fault severity levels aligned with Universal Command and Control Interface (UCI) fault definitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FaultSeverity {
    /// Normal operation.
    Nominal,
    /// Cautionary degradation noticed.
    Caution,
    /// Warning state requiring attention.
    Warning,
    /// Component or subsystem failure.
    Failed,
}

/// System-level aggregated health status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SystemHealthState {
    /// All managed services are healthy across runtime and observed functional status.
    Healthy,
    /// One or more services are degraded, unknown, unsatisfied, or have stale OMS telemetry.
    Degraded,
    /// One or more services have failed runtime execution or reported inoperable functional status.
    Faulted,
}

impl SystemHealthState {
    /// Return the canonical kebab-case string representation (`"healthy"`, `"degraded"`, or `"faulted"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Faulted => "faulted",
        }
    }
}

impl std::fmt::Display for SystemHealthState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
