//! External Hypertext Transfer Protocol (HTTP) readiness monitor adapter.
//!
//! Tracks externally managed services (such as an existing Compose or remote stack)
//! without spawning or terminating local processes, allowing the controller's HTTP
//! readiness prober and status publisher to monitor their health endpoints.

use crate::adapters::container::is_valid_service_id;
use crate::adapters::{AdapterError, AdapterOptions, RuntimeAdapter, RuntimeObservation};
use async_trait::async_trait;
use dashmap::DashSet;
use std::sync::Arc;
use tracing::info;

/// Validate that an HTTP monitor target host reference is non-empty and free of whitespace,
/// control characters, port/scheme delimiters, or URL paths.
#[must_use]
pub fn is_valid_http_host_reference(reference: &str) -> bool {
    let trimmed = reference.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('-')
        || trimmed.contains('/')
        || trimmed.contains("://")
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return false;
    }
    if trimmed.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }
    !trimmed.contains(':')
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
}

/// Runtime adapter for externally managed services monitored via HTTP readiness probes.
#[derive(Debug, Clone, Default)]
pub struct HttpMonitorAdapter {
    active_handles: Arc<DashSet<String>>,
}

impl HttpMonitorAdapter {
    /// Create a new external HTTP monitor adapter instance.
    #[must_use]
    pub fn new() -> Self {
        Self {
            active_handles: Arc::new(DashSet::new()),
        }
    }
}

#[async_trait]
impl RuntimeAdapter for HttpMonitorAdapter {
    async fn start(
        &self,
        id: &str,
        reference: &str,
        _options: AdapterOptions<'_>,
    ) -> Result<String, AdapterError> {
        if !is_valid_service_id(id) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid service identifier '{id}'"),
            });
        }

        if !is_valid_http_host_reference(reference) {
            return Err(AdapterError::StartFailed {
                id: id.to_string(),
                reason: format!("Invalid HTTP target host reference '{reference}'"),
            });
        }

        let handle = format!("http://{}:{id}", reference.trim());
        info!(
            service = id,
            target_host = reference.trim(),
            "Registered external HTTP-monitored service"
        );
        self.active_handles.insert(handle.clone());
        Ok(handle)
    }

    async fn stop(&self, id: &str, handle: &str) -> Result<(), AdapterError> {
        info!(
            service = id,
            handle = handle,
            "Unregistering external HTTP-monitored service"
        );
        self.active_handles.remove(handle);
        Ok(())
    }

    async fn remove(&self, _id: &str, handle: &str) -> Result<(), AdapterError> {
        self.active_handles.remove(handle);
        Ok(())
    }

    async fn observe(&self, handle: &str) -> RuntimeObservation {
        if self.active_handles.contains(handle) {
            RuntimeObservation::Running {
                handle: handle.to_string(),
            }
        } else {
            RuntimeObservation::Stopped { exit_code: Some(0) }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn registers_observes_and_stops_external_http_monitored_service() {
        let adapter = HttpMonitorAdapter::new();
        let handle = adapter
            .start("sleet", "127.0.0.1", AdapterOptions::default())
            .await
            .expect("valid http monitor should start");
        assert_eq!(handle, "http://127.0.0.1:sleet");
        assert_eq!(
            adapter.observe(&handle).await,
            RuntimeObservation::Running {
                handle: handle.clone()
            }
        );

        adapter
            .stop("sleet", &handle)
            .await
            .expect("stop should succeed");
        assert_eq!(
            adapter.observe(&handle).await,
            RuntimeObservation::Stopped { exit_code: Some(0) }
        );
    }

    #[tokio::test]
    async fn rejects_invalid_id_or_host_reference() {
        let adapter = HttpMonitorAdapter::new();
        assert!(
            adapter
                .start("-bad", "127.0.0.1", AdapterOptions::default())
                .await
                .is_err()
        );
        assert!(
            adapter
                .start("sleet", "http://127.0.0.1/path", AdapterOptions::default())
                .await
                .is_err()
        );
        assert!(
            adapter
                .start("sleet", "127.0.0.1:8080", AdapterOptions::default())
                .await
                .is_err()
        );
        assert!(is_valid_http_host_reference("::1"));
        assert!(is_valid_http_host_reference("sleet.hwsk.local"));
    }
}
