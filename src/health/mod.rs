//! Health aggregation and Universal Command and Control Interface (UCI) message transformation module.

pub mod engine;
pub mod models;
pub mod server;
pub mod uci_mapper;

pub use engine::HealthEngine;
pub use models::{FaultSeverity, SystemHealthState};
pub use server::{
    ControllerStatusResponse, ServiceStatusView, run_self_health_check, start_health_server,
};
pub use uci_mapper::{
    CONTROLLER_SERVICE_LABEL, CONTROLLER_SUBSYSTEM_LABEL, OperatorNotificationEnvelope,
    ServiceStatusEnvelope, SubsystemStatusEnvelope, UCI_SCHEMA_VERSION, UciIdentityConfig,
    UciMapper, subsystem_state_for_health,
};
