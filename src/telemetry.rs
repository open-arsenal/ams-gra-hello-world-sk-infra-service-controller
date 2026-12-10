//! Telemetry and tracing subscriber initialization module.

use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

/// Resolve log filter based on env var, Command-Line Interface (CLI) level, or default config.
#[allow(clippy::option_if_let_else)]
#[must_use]
pub fn resolve_filter(
    env_val: Option<String>,
    cli: Option<&str>,
    config: Option<&str>,
) -> EnvFilter {
    if let Some(env) = env_val {
        EnvFilter::new(env)
    } else if let Some(cli_level) = cli {
        EnvFilter::new(cli_level)
    } else if let Some(config_level) = config {
        EnvFilter::new(config_level)
    } else {
        EnvFilter::new("service_controller=info")
    }
}

/// Initialize tracing subscriber with optional log format, level, and OpenTelemetry Protocol (OTLP) trace export.
pub fn init_tracing(log_format: &str, log_level: Option<&str>, otlp_endpoint: Option<&str>) {
    let env_val = std::env::var("RUST_LOG").ok();
    let env_filter = resolve_filter(env_val, None, log_level);
    let is_json = log_format.trim().eq_ignore_ascii_case("json");

    #[cfg(feature = "otlp")]
    if let Some(endpoint) = otlp_endpoint {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_otlp::WithExportConfig;
        use opentelemetry_sdk::Resource;

        let exporter_res = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint.to_owned())
            .build();

        if let Ok(exporter) = exporter_res {
            let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
                .with_batch_exporter(exporter)
                .with_resource(
                    Resource::builder_empty()
                        .with_attributes([opentelemetry::KeyValue::new(
                            "service.name",
                            "service-controller",
                        )])
                        .build(),
                )
                .build();
            let tracer = provider.tracer("service-controller");

            if is_json {
                let _ = tracing_subscriber::registry()
                    .with(env_filter)
                    .with(
                        fmt::layer()
                            .json()
                            .with_target(true)
                            .with_current_span(true),
                    )
                    .with(tracing_opentelemetry::layer().with_tracer(tracer))
                    .try_init();
            } else {
                let _ = tracing_subscriber::registry()
                    .with(env_filter)
                    .with(fmt::layer().with_target(true))
                    .with(tracing_opentelemetry::layer().with_tracer(tracer))
                    .try_init();
            }
            return;
        }
    }

    if is_json {
        let _ = tracing_subscriber::registry()
            .with(env_filter)
            .with(
                fmt::layer()
                    .json()
                    .with_target(true)
                    .with_current_span(true),
            )
            .try_init();
    } else {
        let _ = tracing_subscriber::registry()
            .with(env_filter)
            .with(fmt::layer().with_target(true))
            .try_init();
    }

    #[cfg(not(feature = "otlp"))]
    if otlp_endpoint.is_some() {
        tracing::warn!(
            "otlp_endpoint is configured but 'otlp' feature is disabled; traces will not be exported"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_filter_env_precedence() {
        let filter = resolve_filter(Some("debug".to_string()), Some("info"), Some("warn"));
        assert_eq!(filter.to_string(), "debug");
    }

    #[test]
    fn resolve_filter_cli_precedence() {
        let filter = resolve_filter(None, Some("warn"), Some("error"));
        assert_eq!(filter.to_string(), "warn");
    }

    #[test]
    fn resolve_filter_config_fallback() {
        let filter = resolve_filter(None, None, Some("trace"));
        assert_eq!(filter.to_string(), "trace");
    }

    #[test]
    fn resolve_filter_default() {
        let filter = resolve_filter(None, None, None);
        assert_eq!(filter.to_string(), "service_controller=info");
    }

    #[test]
    fn formats_structured_lifecycle_transition_in_text_and_json_modes() {
        use crate::config::{RuntimeType, ServiceDefinition};
        use crate::registry::{ControllerState, ServiceRegistry};
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct SharedBuf(Arc<Mutex<Vec<u8>>>);

        impl std::io::Write for SharedBuf {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let json_buf = SharedBuf::default();
        let json_writer = json_buf.clone();
        let json_dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                fmt::layer()
                    .json()
                    .with_ansi(false)
                    .with_writer(move || json_writer.clone()),
            ),
        );

        let text_buf = SharedBuf::default();
        let text_writer = text_buf.clone();
        let text_dispatch = tracing::Dispatch::new(
            tracing_subscriber::registry().with(
                fmt::layer()
                    .with_ansi(false)
                    .with_writer(move || text_writer.clone()),
            ),
        );

        tracing::dispatcher::with_default(&json_dispatch, || {
            tracing::callsite::rebuild_interest_cache();
            let reg = ServiceRegistry::with_run_id("sc-json-1");
            reg.set_controller_state(ControllerState::Reconciling);
            reg.register(ServiceDefinition {
                id: "sleet".to_string(),
                runtime: RuntimeType::Container,
                reference: "sleet:latest".to_string(),
                ..Default::default()
            });
        });
        let json_out = String::from_utf8(json_buf.0.lock().unwrap().clone()).unwrap();
        assert!(json_out.contains("\"target\":\"service_controller::lifecycle\""));
        assert!(json_out.contains("\"event_type\":\"lifecycle_transition\""));
        assert!(json_out.contains("\"run_id\":\"sc-json-1\""));
        assert!(json_out.contains("\"new_state\":\"reconciling\""));
        assert!(json_out.contains("\"service_id\":\"sleet\""));

        tracing::dispatcher::with_default(&text_dispatch, || {
            tracing::callsite::rebuild_interest_cache();
            let reg = ServiceRegistry::with_run_id("sc-text-1");
            reg.set_controller_state(ControllerState::Running);
        });
        let text_out = String::from_utf8(text_buf.0.lock().unwrap().clone()).unwrap();
        assert!(text_out.contains("service_controller::lifecycle"));
        assert!(text_out.contains("event_type=\"lifecycle_transition\""));
        assert!(text_out.contains("run_id=sc-text-1"));
        assert!(text_out.contains("new_state=running"));
    }
}
