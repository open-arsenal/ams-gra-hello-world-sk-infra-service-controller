//! Configuration loading and schema validation module.

pub mod service;

pub use service::{
    ConfigError, DesiredState, HealthCheckConfig, InterfacesConfig, LifecycleConfig,
    OmsInterfaceConfig, ResourceConfig, RestartPolicy, RuntimeType, ServiceDefinition,
    ValidationIssue,
};

use std::env;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;

/// Parsed Command-Line Interface (CLI) invocation action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    /// Display help information and exit.
    Help,
    /// Display version information and exit.
    Version,
    /// Probe the local operational `/health` endpoint and exit.
    HealthCheck,
    /// Run the controller with an optional explicit path argument.
    Run {
        /// Optional explicit CLI configuration path.
        cli_path: Option<PathBuf>,
    },
}

/// Validate and parse Command-Line Interface (CLI) arguments, failing fast on unknown flags or extra positional arguments.
///
/// # Errors
///
/// Returns an error string naming the invalid flag or extra argument.
pub fn parse_cli_args(args: &[String]) -> Result<CliAction, String> {
    let mut cli_path: Option<PathBuf> = None;

    for arg in args.iter().skip(1) {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliAction::Help),
            "-v" | "--version" => return Ok(CliAction::Version),
            "--health-check" => return Ok(CliAction::HealthCheck),
            flag if flag.starts_with('-') => {
                return Err(format!("Unknown CLI flag '{flag}'"));
            }
            path_arg => {
                if path_arg.trim().is_empty() {
                    return Err("CLI configuration path argument must not be empty".to_string());
                }
                if cli_path.is_some() {
                    return Err(format!(
                        "Unexpected extra positional CLI argument '{path_arg}'"
                    ));
                }
                cli_path = Some(PathBuf::from(path_arg));
            }
        }
    }

    Ok(CliAction::Run { cli_path })
}

/// Validated controller-level environment variable settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControllerEnvConfig {
    /// Operational HTTP server bind address (default `127.0.0.1`).
    pub health_address: IpAddr,
    /// Operational HTTP server bind port (`1..=65535`).
    pub health_port: u16,
    /// Structured log format (`"text"` or `"json"`).
    pub log_format: String,
    /// Systemd execution mode (`"system"` or `"user"`).
    pub systemd_mode: String,
    /// Optional explicit container runtime override (`"podman"` or `"docker"`).
    pub container_runtime: Option<String>,
}

impl ControllerEnvConfig {
    /// Load and validate controller environment variables, failing fast on invalid values.
    ///
    /// # Errors
    ///
    /// Returns an error naming the invalid environment variable and value.
    pub fn from_env() -> Result<Self, String> {
        let log_format_var = first_non_empty_env(&["SERVICE_CONTROLLER_LOG_FORMAT", "LOG_FORMAT"]);
        let health_address_var =
            first_non_empty_env(&["SERVICE_CONTROLLER_HEALTH_ADDRESS", "HEALTH_ADDRESS"]);
        let health_port_var =
            first_non_empty_env(&["SERVICE_CONTROLLER_HEALTH_PORT", "HEALTH_PORT"]);
        let systemd_mode_var = first_non_empty_env(&["SERVICE_CONTROLLER_SYSTEMD_MODE"]);
        let container_runtime_var =
            first_non_empty_env(&["SERVICE_CONTROLLER_CONTAINER_RUNTIME", "CONTAINER_RUNTIME"]);

        Self::validate_values(
            log_format_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            health_address_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            health_port_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            systemd_mode_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            container_runtime_var
                .as_ref()
                .map(|(k, v)| (*k, v.as_str())),
        )
    }

    fn validate_values(
        log_format_var: Option<(&str, &str)>,
        health_address_var: Option<(&str, &str)>,
        health_port_var: Option<(&str, &str)>,
        systemd_mode_var: Option<(&str, &str)>,
        container_runtime_var: Option<(&str, &str)>,
    ) -> Result<Self, String> {
        let log_format = match log_format_var {
            Some((var_name, val)) => {
                let normalized = val.trim().to_ascii_lowercase();
                if normalized != "text" && normalized != "json" {
                    return Err(format!(
                        "Invalid {var_name} value '{val}': expected 'text' or 'json'"
                    ));
                }
                normalized
            }
            None => "text".to_string(),
        };

        let health_address = match health_address_var {
            Some((var_name, val)) => val.trim().parse::<IpAddr>().map_err(|_| {
                format!("Invalid {var_name} value '{val}': expected a valid IPv4 or IPv6 address")
            })?,
            None => IpAddr::V4(Ipv4Addr::LOCALHOST),
        };

        let health_port = match health_port_var {
            Some((var_name, val)) => {
                let port = val.trim().parse::<u16>().map_err(|_| {
                    format!(
                        "Invalid {var_name} value '{val}': expected an integer port in 1..=65535"
                    )
                })?;
                if port == 0 {
                    return Err(format!(
                        "Invalid {var_name} value '0': port must be in 1..=65535"
                    ));
                }
                port
            }
            None => 21324,
        };

        let systemd_mode = match systemd_mode_var {
            Some((var_name, val)) => {
                let normalized = val.trim().to_ascii_lowercase();
                if normalized != "system" && normalized != "user" {
                    return Err(format!(
                        "Invalid {var_name} value '{val}': expected 'system' or 'user'"
                    ));
                }
                normalized
            }
            None => "system".to_string(),
        };

        let container_runtime = match container_runtime_var {
            Some((var_name, val)) => {
                let normalized = val.trim().to_ascii_lowercase();
                if normalized != "podman" && normalized != "docker" {
                    return Err(format!(
                        "Invalid {var_name} value '{val}': expected 'podman' or 'docker'"
                    ));
                }
                Some(normalized)
            }
            None => None,
        };

        Ok(Self {
            health_address,
            health_port,
            log_format,
            systemd_mode,
            container_runtime,
        })
    }
}

/// Return the first environment variable in `names` that is set and non-empty after trimming.
pub(crate) fn first_non_empty_env<'a>(names: &[&'a str]) -> Option<(&'a str, String)> {
    names.iter().find_map(|&name| {
        env::var(name)
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .map(|v| (name, v))
    })
}

/// Resolve the default configuration file or directory target path from `SERVICE_CONTROLLER_SERVICES_DIR`.
#[must_use]
pub fn resolve_default_target_path() -> Option<PathBuf> {
    let sc_dir = env::var("SERVICE_CONTROLLER_SERVICES_DIR").ok();
    resolve_target_path_with_env(&[], sc_dir.as_deref())
}

/// Resolve the configuration file or directory target path from CLI args or `SERVICE_CONTROLLER_SERVICES_DIR`.
#[must_use]
pub fn resolve_target_path(args: &[String]) -> Option<PathBuf> {
    let sc_dir = env::var("SERVICE_CONTROLLER_SERVICES_DIR").ok();
    resolve_target_path_with_env(args, sc_dir.as_deref())
}

fn resolve_target_path_with_env(
    args: &[String],
    service_controller_dir: Option<&str>,
) -> Option<PathBuf> {
    if let Some(arg) = args.get(1).filter(|a| !a.trim().is_empty()) {
        return Some(PathBuf::from(arg));
    }

    service_controller_dir
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_service_controller_services_dir_and_cli_path() {
        let args = vec!["service-controller".to_string()];
        assert_eq!(
            resolve_target_path_with_env(&args, Some("examples/container")),
            Some(PathBuf::from("examples/container"))
        );
        assert_eq!(resolve_target_path_with_env(&args, None), None);
        assert_eq!(resolve_target_path_with_env(&args, Some("   ")), None);

        let missing_cli = vec![
            "service-controller".to_string(),
            "/nonexistent/explicit/service.yaml".to_string(),
        ];
        assert_eq!(
            resolve_target_path_with_env(&missing_cli, Some("examples/container")),
            Some(PathBuf::from("/nonexistent/explicit/service.yaml"))
        );
    }

    #[test]
    fn parses_and_rejects_invalid_cli_arguments() {
        assert_eq!(
            parse_cli_args(&["service-controller".to_string(), "--help".to_string()]),
            Ok(CliAction::Help)
        );
        assert_eq!(
            parse_cli_args(&["service-controller".to_string(), "-v".to_string()]),
            Ok(CliAction::Version)
        );
        assert_eq!(
            parse_cli_args(&[
                "service-controller".to_string(),
                "examples/container".to_string()
            ]),
            Ok(CliAction::Run {
                cli_path: Some(PathBuf::from("examples/container"))
            })
        );
        assert!(
            parse_cli_args(&["service-controller".to_string(), "--unknown".to_string()]).is_err()
        );
        assert!(
            parse_cli_args(&[
                "service-controller".to_string(),
                "a.yaml".to_string(),
                "b.yaml".to_string()
            ])
            .is_err()
        );
    }

    #[test]
    fn validates_controller_environment_variables() {
        let defaults = ControllerEnvConfig::validate_values(None, None, None, None, None).unwrap();
        assert_eq!(defaults.health_address, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!(defaults.health_port, 21324);
        assert_eq!(defaults.log_format, "text");
        assert_eq!(defaults.systemd_mode, "system");
        assert_eq!(defaults.container_runtime, None);

        let custom = ControllerEnvConfig::validate_values(
            Some(("SERVICE_CONTROLLER_LOG_FORMAT", "JSON")),
            Some(("SERVICE_CONTROLLER_HEALTH_ADDRESS", " 0.0.0.0 ")),
            Some(("SERVICE_CONTROLLER_HEALTH_PORT", "18080")),
            Some(("SERVICE_CONTROLLER_SYSTEMD_MODE", "user")),
            Some(("CONTAINER_RUNTIME", " Docker ")),
        )
        .unwrap();
        assert_eq!(custom.health_address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!(custom.health_port, 18080);
        assert_eq!(custom.log_format, "json");
        assert_eq!(custom.systemd_mode, "user");
        assert_eq!(custom.container_runtime.as_deref(), Some("docker"));

        for invalid in [
            (
                Some(("SERVICE_CONTROLLER_LOG_FORMAT", "xml")),
                None,
                None,
                None,
                None,
            ),
            (
                None,
                None,
                Some(("SERVICE_CONTROLLER_HEALTH_PORT", "0")),
                None,
                None,
            ),
            (
                None,
                None,
                Some(("SERVICE_CONTROLLER_HEALTH_PORT", "invalid")),
                None,
                None,
            ),
            (
                None,
                None,
                None,
                Some(("SERVICE_CONTROLLER_SYSTEMD_MODE", "invalid")),
                None,
            ),
            (
                None,
                None,
                None,
                None,
                Some(("SERVICE_CONTROLLER_CONTAINER_RUNTIME", "nerdctl")),
            ),
            (None, None, None, None, Some(("CONTAINER_RUNTIME", ""))),
        ] {
            assert!(
                ControllerEnvConfig::validate_values(
                    invalid.0, invalid.1, invalid.2, invalid.3, invalid.4,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn validates_health_address_environment_variable() {
        use std::net::Ipv6Addr;

        let default_cfg =
            ControllerEnvConfig::validate_values(None, None, None, None, None).unwrap();
        assert_eq!(default_cfg.health_address, IpAddr::V4(Ipv4Addr::LOCALHOST));

        let ipv4 = ControllerEnvConfig::validate_values(
            None,
            Some(("SERVICE_CONTROLLER_HEALTH_ADDRESS", "0.0.0.0")),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(ipv4.health_address, IpAddr::V4(Ipv4Addr::UNSPECIFIED));

        let ipv6 = ControllerEnvConfig::validate_values(
            None,
            Some(("HEALTH_ADDRESS", "::1")),
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(ipv6.health_address, IpAddr::V6(Ipv6Addr::LOCALHOST));

        let err = ControllerEnvConfig::validate_values(
            None,
            Some(("SERVICE_CONTROLLER_HEALTH_ADDRESS", "not-an-ip")),
            None,
            None,
            None,
        )
        .unwrap_err();
        assert!(err.contains("SERVICE_CONTROLLER_HEALTH_ADDRESS"), "{err}");
        assert!(err.contains("not-an-ip"), "{err}");

        assert!(
            ControllerEnvConfig::validate_values(
                None,
                Some(("HEALTH_ADDRESS", "127.0.0.1:21324")),
                None,
                None,
                None,
            )
            .is_err()
        );
    }
}
