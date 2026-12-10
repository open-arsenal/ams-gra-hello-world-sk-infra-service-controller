//! Thread-safe service registry and state tracking module.

pub mod state;

pub use state::{
    ControllerState, DEFAULT_FUNCTIONAL_STATUS_TTL_SECS, DEFAULT_MAX_PROBE_AGE_SECS,
    FunctionalStatusRecord, FunctionalStatusState, LifecycleEvent, LifecycleEventScope,
    ReadinessBasis, ReadinessRecord, ReadinessState, RuntimeObservationRecord, ServiceRecord,
    ServiceRegistry, ServiceState, retry_backoff_duration,
};
