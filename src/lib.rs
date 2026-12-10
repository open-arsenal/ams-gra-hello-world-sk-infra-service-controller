//! Service Lifecycle Controller library.
//!
//! Provides Minimum Procurable Unit (MPU) service configuration parsing, runtime adapter
//! interfaces, thread-safe service and controller state tracking, lifecycle reconciliation,
//! and Universal Command and Control Interface (UCI) health and Built-In Test (BIT) status
//! aggregation over Open Mission Systems (OMS) Critical Abstraction Layer (CAL) and OMS
//! WebSocket Protocol (OWP) interfaces as part of the Agile Mission Suite Government
//! Reference Architecture (AMS GRA) Mission Agnostic Service Infrastructure (MASI).

pub mod adapters;
pub mod config;
pub mod health;
pub mod lifecycle;
pub mod oms;
pub mod registry;
pub mod telemetry;
