//! Health aggregation engine and status ingestion.

use crate::health::models::SystemHealthState;
use crate::registry::{FunctionalStatusState, ServiceRegistry};
use sleet_types::uci::v2_5::{
    ServiceStateEnum, ServiceStatusMt, SubsystemStateEnum, SubsystemStatusMt,
};
use std::sync::Arc;
use std::time::Instant;

/// Engine that computes aggregated service health for Mission Agnostic Service Infrastructure (MASI) status reporting and ingests status events.
pub struct HealthEngine {
    registry: Arc<ServiceRegistry>,
}

impl HealthEngine {
    /// Create a new health aggregation engine.
    #[must_use]
    pub const fn new(registry: Arc<ServiceRegistry>) -> Self {
        Self { registry }
    }

    /// Compute current aggregated system health based on authoritative controller service states.
    #[must_use]
    pub fn evaluate_health(&self) -> SystemHealthState {
        self.registry.evaluate_system_health()
    }

    /// Ingest a typed UCI v2.5 `ServiceStatus` message for a resolved managed service identifier
    /// without mutating controller lifecycle state (`ServiceRecord::state`).
    pub fn ingest_uci_service_status(&self, status: &ServiceStatusMt, target_service_id: &str) {
        let (functional_state, raw_status) = match status.message_data.service_state {
            ServiceStateEnum::Normal => (FunctionalStatusState::Nominal, "NORMAL"),
            ServiceStateEnum::Initializing => (FunctionalStatusState::Degraded, "INITIALIZING"),
            ServiceStateEnum::Degraded => (FunctionalStatusState::Degraded, "DEGRADED"),
            ServiceStateEnum::Paused => (FunctionalStatusState::Degraded, "PAUSED"),
            ServiceStateEnum::Inoperable => (FunctionalStatusState::Failed, "INOPERABLE"),
        };
        let reason = status
            .message_data
            .service_state_reason
            .first()
            .and_then(|r| r.description.clone());
        self.registry.record_functional_status(
            target_service_id,
            functional_state,
            raw_status,
            reason,
            Instant::now(),
        );
    }

    /// Ingest a typed UCI v2.5 `SubsystemStatus` message for a resolved managed service identifier
    /// without mutating controller lifecycle state (`ServiceRecord::state`).
    pub fn ingest_uci_subsystem_status(&self, status: &SubsystemStatusMt, target_service_id: &str) {
        let (functional_state, raw_status) = match status.message_data.subsystem_state {
            SubsystemStateEnum::Operate => (FunctionalStatusState::Nominal, "OPERATE"),
            SubsystemStateEnum::Standby => (FunctionalStatusState::Nominal, "STANDBY"),
            SubsystemStateEnum::Unknown => (FunctionalStatusState::Degraded, "UNKNOWN"),
            SubsystemStateEnum::PreInitialization => {
                (FunctionalStatusState::Degraded, "PRE_INITIALIZATION")
            }
            SubsystemStateEnum::Initialization => {
                (FunctionalStatusState::Degraded, "INITIALIZATION")
            }
            SubsystemStateEnum::OperateRxOnly => {
                (FunctionalStatusState::Degraded, "OPERATE_RX_ONLY")
            }
            SubsystemStateEnum::OperateTxOnly => {
                (FunctionalStatusState::Degraded, "OPERATE_TX_ONLY")
            }
            SubsystemStateEnum::Maintenance => (FunctionalStatusState::Degraded, "MAINTENANCE"),
            SubsystemStateEnum::Calibration => (FunctionalStatusState::Degraded, "CALIBRATION"),
            SubsystemStateEnum::InitiatedBit => (FunctionalStatusState::Degraded, "INITIATED_BIT"),
            SubsystemStateEnum::Degraded => (FunctionalStatusState::Degraded, "DEGRADED"),
            SubsystemStateEnum::NotInstalled => (FunctionalStatusState::Failed, "NOT_INSTALLED"),
            SubsystemStateEnum::Off => (FunctionalStatusState::Failed, "OFF"),
            SubsystemStateEnum::Shutdown => (FunctionalStatusState::Failed, "SHUTDOWN"),
        };
        let reason = status
            .message_data
            .subsystem_state_reason
            .first()
            .and_then(|r| r.description.clone());
        self.registry.record_functional_status(
            target_service_id,
            functional_state,
            raw_status,
            reason,
            Instant::now(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{InterfacesConfig, OmsInterfaceConfig, RuntimeType, ServiceDefinition};
    use crate::health::UciMapper;
    use crate::registry::ServiceState;
    use std::time::Duration;

    fn test_definition(id: &str) -> ServiceDefinition {
        ServiceDefinition {
            id: id.to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            ..Default::default()
        }
    }

    fn oms_test_definition(id: &str) -> ServiceDefinition {
        ServiceDefinition {
            id: id.to_string(),
            runtime: RuntimeType::Binary,
            reference: "test".to_string(),
            interfaces: Some(InterfacesConfig {
                oms: Some(OmsInterfaceConfig {
                    protocol: Some("owp".to_string()),
                    service_id: Some(id.to_string()),
                    publish: vec!["ServiceStatus".to_string()],
                    subscribe: Vec::new(),
                }),
                mel: None,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn evaluates_initial_health_as_healthy() {
        let registry = Arc::new(ServiceRegistry::new());
        let engine = HealthEngine::new(registry);
        assert_eq!(engine.evaluate_health(), SystemHealthState::Healthy);
    }

    #[test]
    fn evaluates_failed_service_as_faulted() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_definition("s1"));
        registry.update_state("s1", ServiceState::Failed);

        let engine = HealthEngine::new(registry);
        assert_eq!(engine.evaluate_health(), SystemHealthState::Faulted);
    }

    #[test]
    fn evaluates_degraded_and_unknown_services_as_degraded() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_definition("s1"));
        let engine = HealthEngine::new(Arc::clone(&registry));

        // Registered (not yet started/ready) is not satisfied -> Degraded
        assert_eq!(engine.evaluate_health(), SystemHealthState::Degraded);

        for non_ready in [
            ServiceState::Pending,
            ServiceState::Starting,
            ServiceState::Running,
            ServiceState::Degraded,
            ServiceState::Stopping,
            ServiceState::Stopped,
            ServiceState::Unknown,
        ] {
            registry.update_state("s1", non_ready);
            assert_eq!(
                engine.evaluate_health(),
                SystemHealthState::Degraded,
                "state {non_ready:?} should evaluate as Degraded"
            );
        }

        registry.record_start("s1", "pid-1");
        assert_eq!(engine.evaluate_health(), SystemHealthState::Healthy);
    }

    #[test]
    fn ingests_typed_uci_status_into_engine_health_without_altering_lifecycle_state() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(oms_test_definition("squall"));
        registry.record_start("squall", "pid-99");
        let engine = HealthEngine::new(Arc::clone(&registry));
        let mapper = UciMapper::test_fixture();

        assert_eq!(engine.evaluate_health(), SystemHealthState::Healthy);

        let degraded =
            mapper.build_service_status(SystemHealthState::Degraded, Duration::from_secs(5));
        engine.ingest_uci_service_status(&degraded.service_status, "squall");
        assert_eq!(engine.evaluate_health(), SystemHealthState::Degraded);
        assert_eq!(
            registry.get_service("squall").unwrap().state,
            ServiceState::Ready
        );

        let faulted =
            mapper.build_service_status(SystemHealthState::Faulted, Duration::from_secs(5));
        engine.ingest_uci_service_status(&faulted.service_status, "squall");
        assert_eq!(engine.evaluate_health(), SystemHealthState::Faulted);
        assert_eq!(
            registry.get_service("squall").unwrap().state,
            ServiceState::Ready
        );

        let mut sub_operate = mapper.build_subsystem_status(SystemHealthState::Healthy);
        sub_operate.subsystem_status.message_data.subsystem_state = SubsystemStateEnum::Operate;
        engine.ingest_uci_subsystem_status(&sub_operate.subsystem_status, "squall");
        assert_eq!(engine.evaluate_health(), SystemHealthState::Healthy);
    }
}
