//! Universal Command and Control Interface (UCI) v2.5 message builders conforming to Sleet XSD (`002.5.0`).

use crate::config::first_non_empty_env;
use crate::health::models::SystemHealthState;
use crate::registry::state::format_utc_now_rfc3339;
use serde::{Deserialize, Serialize};
use sleet_types::uci::v2_5::{
    AboutType, CannotComplyEnum, CannotComplyType, ClassificationEnum, HeaderType, MessageModeEnum,
    MissionIdType, NotificationCategoryEnum, NotificationSeverityEnum, NotificationSourceType,
    OperatorNotificationIdType, OperatorNotificationMdt, OperatorNotificationMt,
    OwnerProducerChoiceType, OwnerProducerEnum, SecurityInformationType, ServiceIdType,
    ServiceStateEnum, ServiceStatusMdt, ServiceStatusMt, SubsystemIdType, SubsystemStateEnum,
    SubsystemStatusMdt, SubsystemStatusMt, SystemIdType,
};
use std::time::Duration;
use uuid::Uuid;

/// Canonical UCI schema version string.
pub const UCI_SCHEMA_VERSION: &str = "002.5.0";
/// Canonical OMS/UCI service label for the service controller.
pub const CONTROLLER_SERVICE_LABEL: &str = "service-controller";
/// Canonical UCI subsystem label for the MASI service controller subsystem.
pub const CONTROLLER_SUBSYSTEM_LABEL: &str = "masi-service-controller";
/// Model string for `SubsystemStatus.MessageData.About.Model` (`VisibleString32Type`, max 32 chars).
const CONTROLLER_SUBSYSTEM_MODEL: &str = "MASI-Service-Controller";

/// Root-wrapped UCI v2.5 `ServiceStatus` message envelope (`{"ServiceStatus": ...}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceStatusEnvelope {
    /// UCI v2.5 `ServiceStatusMT` body.
    #[serde(rename = "ServiceStatus")]
    pub service_status: ServiceStatusMt,
}

/// Root-wrapped UCI v2.5 `SubsystemStatus` message envelope (`{"SubsystemStatus": ...}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubsystemStatusEnvelope {
    /// UCI v2.5 `SubsystemStatusMT` body.
    #[serde(rename = "SubsystemStatus")]
    pub subsystem_status: SubsystemStatusMt,
}

/// Root-wrapped UCI v2.5 `OperatorNotification` message envelope (`{"OperatorNotification": ...}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperatorNotificationEnvelope {
    /// UCI v2.5 `OperatorNotificationMT` body.
    #[serde(rename = "OperatorNotification")]
    pub operator_notification: OperatorNotificationMt,
}

/// Identity and header configuration shared across all emitted UCI v2.5 messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UciIdentityConfig {
    /// Namespace UUID used to derive deterministic `UUIDv5` entity identifiers.
    pub namespace_uuid: Uuid,
    /// Logical mission name used for `MessageHeader.MissionID`.
    pub mission_name: String,
    /// Logical system name used for `MessageHeader.SystemID`.
    pub system_name: String,
    /// UCI message mode (`LIVE`, `SIMULATION`, `EXERCISE`, or `NONEXERCISE_SIMULATION`).
    pub mode: MessageModeEnum,
}

impl UciIdentityConfig {
    /// Load and validate required UCI identity settings from environment variables.
    ///
    /// All four values are required with zero fallback defaults when the OMS bridge is enabled:
    /// - `SERVICE_CONTROLLER_NAMESPACE_UUID` / `NAMESPACE_UUID`
    /// - `SERVICE_CONTROLLER_MISSION_NAME` / `MISSION_NAME`
    /// - `SERVICE_CONTROLLER_SYSTEM_NAME` / `SYSTEM_NAME`
    /// - `SERVICE_CONTROLLER_UCI_MODE` (`LIVE`, `SIMULATION`, `EXERCISE`, `NONEXERCISE_SIMULATION`)
    pub fn from_env() -> Result<Self, String> {
        let ns_var = first_non_empty_env(&["SERVICE_CONTROLLER_NAMESPACE_UUID", "NAMESPACE_UUID"]);
        let mission_var = first_non_empty_env(&["SERVICE_CONTROLLER_MISSION_NAME", "MISSION_NAME"]);
        let system_var = first_non_empty_env(&["SERVICE_CONTROLLER_SYSTEM_NAME", "SYSTEM_NAME"]);
        let mode_var = first_non_empty_env(&["SERVICE_CONTROLLER_UCI_MODE"]);

        Self::from_values(
            ns_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            mission_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            system_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            mode_var.as_ref().map(|(k, v)| (*k, v.as_str())),
        )
    }

    fn from_values(
        ns_var: Option<(&str, &str)>,
        mission_var: Option<(&str, &str)>,
        system_var: Option<(&str, &str)>,
        mode_var: Option<(&str, &str)>,
    ) -> Result<Self, String> {
        let mut missing = Vec::new();
        let ns_pair = require_non_blank(
            ns_var,
            "SERVICE_CONTROLLER_NAMESPACE_UUID/NAMESPACE_UUID",
            &mut missing,
        );
        let mission_pair = require_non_blank(
            mission_var,
            "SERVICE_CONTROLLER_MISSION_NAME/MISSION_NAME",
            &mut missing,
        );
        let system_pair = require_non_blank(
            system_var,
            "SERVICE_CONTROLLER_SYSTEM_NAME/SYSTEM_NAME",
            &mut missing,
        );
        let mode_pair = require_non_blank(mode_var, "SERVICE_CONTROLLER_UCI_MODE", &mut missing);

        if !missing.is_empty() {
            return Err(format!(
                "Missing or blank required UCI identity environment variable(s): {}",
                missing.join(", ")
            ));
        }

        let (ns_name, ns_str) = ns_pair.expect("checked non-empty");
        let namespace_uuid = Uuid::parse_str(ns_str).map_err(|_| {
            format!("Invalid {ns_name} value '{ns_str}': expected a valid RFC 4122 UUID")
        })?;

        let (mission_name_var, mission_str) = mission_pair.expect("checked non-empty");
        let mission_name = sanitize_visible_string(mission_str, 256).ok_or_else(|| {
            format!(
                "Invalid {mission_name_var} value '{mission_str}': must contain printable ASCII characters"
            )
        })?;

        let (_, system_str) = system_pair.expect("checked non-empty");
        let system_name = system_str.to_owned();

        let (mode_name_var, mode_str) = mode_pair.expect("checked non-empty");
        let mode = parse_message_mode(mode_name_var, mode_str)?;

        Ok(Self {
            namespace_uuid,
            mission_name,
            system_name,
            mode,
        })
    }

    #[cfg(test)]
    pub(crate) fn test_fixture() -> Self {
        Self {
            namespace_uuid: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000")
                .expect("valid test UUID"),
            mission_name: "test-mission".to_owned(),
            system_name: "test-system".to_owned(),
            mode: MessageModeEnum::Simulation,
        }
    }
}

fn require_non_blank<'a>(
    var: Option<(&'a str, &'a str)>,
    fallback_label: &'a str,
    missing: &mut Vec<&'a str>,
) -> Option<(&'a str, &'a str)> {
    if let Some((name, val)) = var {
        let trimmed = val.trim();
        if trimmed.is_empty() {
            missing.push(name);
            None
        } else {
            Some((name, trimmed))
        }
    } else {
        missing.push(fallback_label);
        None
    }
}

/// Map controller [`SystemHealthState`] to the canonical UCI v2.5 [`SubsystemStateEnum`] without allocating.
#[must_use]
pub const fn subsystem_state_for_health(health: SystemHealthState) -> SubsystemStateEnum {
    match health {
        SystemHealthState::Healthy => SubsystemStateEnum::Operate,
        SystemHealthState::Degraded | SystemHealthState::Faulted => SubsystemStateEnum::Degraded,
    }
}

fn parse_message_mode(var_name: &str, val: &str) -> Result<MessageModeEnum, String> {
    match val.trim().to_ascii_uppercase().as_str() {
        "LIVE" => Ok(MessageModeEnum::Live),
        "SIMULATION" => Ok(MessageModeEnum::Simulation),
        "EXERCISE" => Ok(MessageModeEnum::Exercise),
        "NONEXERCISE_SIMULATION" => Ok(MessageModeEnum::NonexerciseSimulation),
        _ => Err(format!(
            "Invalid {var_name} value '{val}': expected 'LIVE', 'SIMULATION', 'EXERCISE', or 'NONEXERCISE_SIMULATION'"
        )),
    }
}

/// Sanitize arbitrary text to match UCI `VisibleString*Type` (`[\x20-\x7E]{1,max_len}`).
pub(crate) fn sanitize_visible_string(input: &str, max_len: usize) -> Option<String> {
    let mut out = String::with_capacity(input.len().min(max_len));
    let mut prev_space = false;

    for ch in input.chars() {
        if out.len() >= max_len {
            break;
        }
        if ch.is_ascii_graphic() {
            out.push(ch);
            prev_space = false;
        } else if ch == ' ' || ch.is_ascii_whitespace() || ch.is_control() {
            if !prev_space && !out.is_empty() {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push('?');
            prev_space = false;
        }
    }

    while out.ends_with(' ') {
        out.pop();
    }

    if out.is_empty() { None } else { Some(out) }
}

/// Builder for XSD-valid UCI v2.5 messages emitted by `service-controller`.
#[derive(Debug, Clone)]
pub struct UciMapper {
    config: UciIdentityConfig,
    mission_uuid: String,
    system_uuid: String,
    service_uuid: String,
    subsystem_uuid: String,
}

impl UciMapper {
    /// Construct a new UCI v2.5 mapper from validated identity configuration.
    #[must_use]
    pub fn new(config: UciIdentityConfig) -> Self {
        let ns = &config.namespace_uuid;
        let mission_uuid = Uuid::new_v5(ns, config.mission_name.as_bytes()).to_string();
        let system_uuid = Uuid::new_v5(ns, config.system_name.as_bytes()).to_string();
        let service_uuid = Uuid::new_v5(ns, CONTROLLER_SERVICE_LABEL.as_bytes()).to_string();
        let subsystem_uuid = Uuid::new_v5(ns, CONTROLLER_SUBSYSTEM_LABEL.as_bytes()).to_string();
        Self {
            config,
            mission_uuid,
            system_uuid,
            service_uuid,
            subsystem_uuid,
        }
    }

    #[cfg(test)]
    pub(crate) fn test_fixture() -> Self {
        Self::new(UciIdentityConfig::test_fixture())
    }

    /// Construct a UCI v2.5 mapper from environment variables.
    pub fn from_env() -> Result<Self, String> {
        Ok(Self::new(UciIdentityConfig::from_env()?))
    }

    /// Return the controller's deterministic `ServiceID.UUID`.
    #[must_use]
    pub fn service_uuid(&self) -> &str {
        &self.service_uuid
    }

    /// Return the controller's deterministic `SubsystemID.UUID`.
    #[must_use]
    pub fn subsystem_uuid(&self) -> &str {
        &self.subsystem_uuid
    }

    /// Return the active UCI message mode.
    #[must_use]
    pub const fn mode(&self) -> &MessageModeEnum {
        &self.config.mode
    }

    fn security_information() -> SecurityInformationType {
        SecurityInformationType {
            classification: ClassificationEnum::U,
            owner_producer: vec![OwnerProducerChoiceType::GovernmentIdentifier {
                government_identifier: OwnerProducerEnum::Usa,
            }],
            joint: None,
            sci_controls: Vec::new(),
            sar_identifier: Vec::new(),
            atomic_energy_markings: Vec::new(),
            dissemination_controls: Vec::new(),
            display_only_to: Vec::new(),
            fgi_source_open: Vec::new(),
            fgi_source_protected: Vec::new(),
            releasable_to: Vec::new(),
            non_ic_markings: Vec::new(),
            classified_by: None,
            compilation_reason: None,
            derivatively_classified_by: None,
            classification_reason: None,
            non_us_controls: Vec::new(),
            derived_from: None,
            declass_date: None,
            declass_event: None,
            declass_exception: Vec::new(),
            has_approximate_markings: None,
            high_water_nato: Vec::new(),
            cui_basic: Vec::new(),
            cui_specified: Vec::new(),
            cui_decontrol_date: None,
            cui_decontrol_event: None,
            cui_controlled_by: None,
            cui_controlled_by_office: None,
            cui_poc: None,
            second_banner_line: Vec::new(),
            handle_via_channels: None,
        }
    }

    fn system_id(&self) -> SystemIdType {
        SystemIdType {
            uuid: self.system_uuid.clone(),
            descriptive_label: None,
        }
    }

    fn service_id(&self) -> ServiceIdType {
        ServiceIdType {
            uuid: self.service_uuid.clone(),
            descriptive_label: Some(CONTROLLER_SERVICE_LABEL.to_owned()),
            service_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
        }
    }

    fn subsystem_id(&self) -> SubsystemIdType {
        SubsystemIdType {
            uuid: self.subsystem_uuid.clone(),
            descriptive_label: Some(CONTROLLER_SUBSYSTEM_LABEL.to_owned()),
        }
    }

    fn mission_id(&self) -> MissionIdType {
        MissionIdType {
            uuid: self.mission_uuid.clone(),
            descriptive_label: Some(self.config.mission_name.clone()),
            version: None,
        }
    }

    fn message_header(&self, timestamp: String) -> HeaderType {
        HeaderType {
            system_id: self.system_id(),
            timestamp,
            schema_version: UCI_SCHEMA_VERSION.to_owned(),
            mode: self.config.mode.clone(),
            service_id: Some(self.service_id()),
            mission_id: Some(self.mission_id()),
        }
    }

    /// Build a root-wrapped UCI v2.5 `ServiceStatus` message for `service-controller`.
    ///
    /// Maps [`SystemHealthState::Healthy`] to `NORMAL`, [`SystemHealthState::Degraded`] to
    /// `DEGRADED`, and [`SystemHealthState::Faulted`] to `INOPERABLE` (the canonical UCI v2.5
    /// `ServiceStateEnum` value for a failed/unusable service).
    #[must_use]
    pub fn build_service_status(
        &self,
        health: SystemHealthState,
        uptime: Duration,
    ) -> ServiceStatusEnvelope {
        let timestamp = format_utc_now_rfc3339();
        let (service_state, service_state_reason) = match health {
            SystemHealthState::Healthy => (ServiceStateEnum::Normal, Vec::new()),
            SystemHealthState::Degraded => (ServiceStateEnum::Degraded, Vec::new()),
            SystemHealthState::Faulted => (
                ServiceStateEnum::Inoperable,
                vec![CannotComplyType {
                    reason: CannotComplyEnum::SystemFault,
                    description: Some("One or more managed services have failed".to_owned()),
                    associated_id: None,
                }],
            ),
        };

        ServiceStatusEnvelope {
            service_status: ServiceStatusMt {
                security_information: Self::security_information(),
                message_header: self.message_header(timestamp),
                message_data: ServiceStatusMdt {
                    service_id: self.service_id(),
                    time_up: format!("PT{}S", uptime.as_secs()),
                    service_state,
                    service_state_reason,
                    predicted_service_state: Vec::new(),
                    enabled_settings: Vec::new(),
                    supported_settings: Vec::new(),
                },
            },
        }
    }

    /// Build a root-wrapped UCI v2.5 `SubsystemStatus` message for `masi-service-controller`.
    ///
    /// Maps [`SystemHealthState::Healthy`] to `OPERATE`, [`SystemHealthState::Degraded`] to
    /// `DEGRADED`, and [`SystemHealthState::Faulted`] to `DEGRADED` with a `SUBSYSTEM_FAULT`
    /// `SubsystemStateReason` (since UCI v2.5 `SubsystemStateEnum` has no separate `FAULTED` variant).
    #[must_use]
    pub fn build_subsystem_status(&self, health: SystemHealthState) -> SubsystemStatusEnvelope {
        let timestamp = format_utc_now_rfc3339();
        let subsystem_state = subsystem_state_for_health(health);
        let subsystem_state_reason = match health {
            SystemHealthState::Healthy | SystemHealthState::Degraded => Vec::new(),
            SystemHealthState::Faulted => vec![CannotComplyType {
                reason: CannotComplyEnum::SubsystemFault,
                description: Some("One or more managed services have failed".to_owned()),
                associated_id: None,
            }],
        };

        SubsystemStatusEnvelope {
            subsystem_status: SubsystemStatusMt {
                security_information: Self::security_information(),
                message_header: self.message_header(timestamp),
                message_data: SubsystemStatusMdt {
                    subsystem_id: self.subsystem_id(),
                    subsystem_state,
                    subsystem_state_reason,
                    predicted_subsystem_state: Vec::new(),
                    enabled_setting: Vec::new(),
                    commandable_subsystem_setting_parameters: Vec::new(),
                    erase_status: None,
                    state_transition_status: None,
                    commandable_subsystem_state: Vec::new(),
                    about: AboutType {
                        model: CONTROLLER_SUBSYSTEM_MODEL.to_owned(),
                        serial_number: None,
                        software_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
                        bootloader_software_version: None,
                        hardware_version: None,
                    },
                    extended_status: None,
                    subsystem_component: Vec::new(),
                },
            },
        }
    }

    /// Build a root-wrapped UCI v2.5 `OperatorNotification` message.
    #[must_use]
    pub fn build_operator_notification(
        &self,
        title: &str,
        details: Option<&str>,
        severity: NotificationSeverityEnum,
    ) -> OperatorNotificationEnvelope {
        let timestamp = format_utc_now_rfc3339();
        let safe_title = sanitize_visible_string(title, 256)
            .unwrap_or_else(|| "Service notification".to_owned());
        let safe_details = details.and_then(|d| sanitize_visible_string(d, 1024));

        OperatorNotificationEnvelope {
            operator_notification: OperatorNotificationMt {
                security_information: Self::security_information(),
                message_header: self.message_header(timestamp.clone()),
                object_state: None,
                message_data: OperatorNotificationMdt {
                    operator_notification_id: OperatorNotificationIdType {
                        uuid: Uuid::new_v4().to_string(),
                        descriptive_label: None,
                    },
                    operator_notification_template: None,
                    operator_notification_template_parameters: Vec::new(),
                    title: safe_title,
                    details: safe_details,
                    category: NotificationCategoryEnum::System,
                    severity,
                    location: None,
                    source: Some(NotificationSourceType {
                        system_id: self.system_id(),
                        service_id: Some(self.service_id()),
                        subsystem_id: Some(self.subsystem_id()),
                        capability_id: None,
                        operator: None,
                    }),
                    actions: None,
                    count: None,
                    occurrence_timestamp: Some(timestamp),
                    priority: None,
                    aural_alert: None,
                    destinations: Vec::new(),
                    associated_message: Vec::new(),
                },
            },
        }
    }

    /// Build a `WARNING` UCI v2.5 `OperatorNotification` for a managed service failure.
    #[must_use]
    pub fn build_service_failed_notification(
        &self,
        service_id: &str,
        reason: Option<&str>,
    ) -> OperatorNotificationEnvelope {
        let title = format!("Managed service '{service_id}' failed");
        let details = reason.map_or_else(
            || format!("Managed service '{service_id}' transitioned to failed state"),
            |r| format!("Managed service '{service_id}' failed: {r}"),
        );
        self.build_operator_notification(&title, Some(&details), NotificationSeverityEnum::Warning)
    }

    /// Build an `INFORMATIONAL` UCI v2.5 `OperatorNotification` for a managed service recovery.
    #[must_use]
    pub fn build_service_recovered_notification(
        &self,
        service_id: &str,
    ) -> OperatorNotificationEnvelope {
        let title = format!("Managed service '{service_id}' recovered");
        let details =
            format!("Managed service '{service_id}' recovered from failed state and is now ready");
        self.build_operator_notification(
            &title,
            Some(&details),
            NotificationSeverityEnum::Informational,
        )
    }

    /// Build a `WARNING` UCI v2.5 `OperatorNotification` when an opted-in service's OMS status becomes stale.
    #[must_use]
    pub fn build_service_status_stale_notification(
        &self,
        service_id: &str,
    ) -> OperatorNotificationEnvelope {
        let title = format!("Managed service '{service_id}' OMS status is stale");
        let details = format!(
            "Managed service '{service_id}' has not reported fresh OMS/UCI status within the staleness window"
        );
        self.build_operator_notification(&title, Some(&details), NotificationSeverityEnum::Warning)
    }

    /// Build an `INFORMATIONAL` UCI v2.5 `OperatorNotification` when a stale service resumes reporting nominal OMS status.
    #[must_use]
    pub fn build_service_status_recovered_notification(
        &self,
        service_id: &str,
    ) -> OperatorNotificationEnvelope {
        let title = format!("Managed service '{service_id}' OMS status recovered");
        let details =
            format!("Managed service '{service_id}' resumed reporting nominal OMS/UCI status");
        self.build_operator_notification(
            &title,
            Some(&details),
            NotificationSeverityEnum::Informational,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_valid_uci_visible_string(s: &str, max_len: usize) -> bool {
        !s.is_empty() && s.len() <= max_len && s.bytes().all(|b| (0x20..=0x7E).contains(&b))
    }

    #[test]
    fn builds_xsd_valid_service_status_envelope() {
        let cfg = UciIdentityConfig::test_fixture();
        let mapper = UciMapper::new(cfg.clone());
        let env = mapper.build_service_status(SystemHealthState::Healthy, Duration::from_secs(42));
        let json = serde_json::to_value(&env).expect("serialize ServiceStatus");

        let root = json.as_object().expect("JSON object root");
        assert_eq!(root.len(), 1);
        assert!(root.contains_key("ServiceStatus"));

        let body = &json["ServiceStatus"];
        assert_eq!(body["SecurityInformation"]["Classification"], "U");
        assert_eq!(
            body["SecurityInformation"]["OwnerProducer"][0]["GovernmentIdentifier"],
            "USA"
        );
        assert_eq!(body["MessageHeader"]["SchemaVersion"], "002.5.0");
        assert_eq!(body["MessageHeader"]["Mode"], "SIMULATION");
        assert!(
            body["MessageHeader"]["SystemID"]
                .get("DescriptiveLabel")
                .is_none()
        );
        assert_eq!(
            body["MessageHeader"]["MissionID"]["DescriptiveLabel"],
            "test-mission"
        );
        assert!(
            body["MessageHeader"]["Timestamp"]
                .as_str()
                .unwrap()
                .ends_with('Z')
        );

        assert_eq!(
            body["MessageData"]["ServiceID"]["UUID"],
            Uuid::new_v5(&cfg.namespace_uuid, b"service-controller").to_string()
        );
        assert_eq!(
            body["MessageData"]["ServiceID"]["DescriptiveLabel"],
            "service-controller"
        );
        assert_eq!(body["MessageData"]["TimeUp"], "PT42S");
        assert_eq!(body["MessageData"]["ServiceState"], "NORMAL");

        let round_trip: ServiceStatusEnvelope =
            serde_json::from_value(json).expect("deserialize ServiceStatusEnvelope");
        assert_eq!(round_trip, env);

        let degraded =
            mapper.build_service_status(SystemHealthState::Degraded, Duration::from_secs(10));
        assert_eq!(
            degraded.service_status.message_data.service_state,
            ServiceStateEnum::Degraded
        );

        let faulted =
            mapper.build_service_status(SystemHealthState::Faulted, Duration::from_secs(10));
        assert_eq!(
            faulted.service_status.message_data.service_state,
            ServiceStateEnum::Inoperable
        );
        assert_eq!(
            faulted.service_status.message_data.service_state_reason[0].reason,
            CannotComplyEnum::SystemFault
        );
    }

    #[test]
    fn builds_xsd_valid_subsystem_status_envelope() {
        let cfg = UciIdentityConfig::test_fixture();
        let mapper = UciMapper::new(cfg.clone());
        let env = mapper.build_subsystem_status(SystemHealthState::Healthy);
        let json = serde_json::to_value(&env).expect("serialize SubsystemStatus");

        let root = json.as_object().expect("JSON object root");
        assert_eq!(root.len(), 1);
        assert!(root.contains_key("SubsystemStatus"));

        let data = &json["SubsystemStatus"]["MessageData"];
        assert_eq!(
            data["SubsystemID"]["UUID"],
            Uuid::new_v5(&cfg.namespace_uuid, b"masi-service-controller").to_string()
        );
        assert_eq!(
            data["SubsystemID"]["DescriptiveLabel"],
            "masi-service-controller"
        );
        assert_eq!(data["SubsystemState"], "OPERATE");
        let model = data["About"]["Model"].as_str().unwrap();
        assert!(is_valid_uci_visible_string(model, 32));

        let round_trip: SubsystemStatusEnvelope =
            serde_json::from_value(json).expect("deserialize SubsystemStatusEnvelope");
        assert_eq!(round_trip, env);

        let degraded = mapper.build_subsystem_status(SystemHealthState::Degraded);
        assert_eq!(
            degraded.subsystem_status.message_data.subsystem_state,
            SubsystemStateEnum::Degraded
        );
        assert!(
            degraded
                .subsystem_status
                .message_data
                .subsystem_state_reason
                .is_empty()
        );

        let faulted = mapper.build_subsystem_status(SystemHealthState::Faulted);
        assert_eq!(
            faulted.subsystem_status.message_data.subsystem_state,
            SubsystemStateEnum::Degraded
        );
        assert_eq!(
            faulted.subsystem_status.message_data.subsystem_state_reason[0].reason,
            CannotComplyEnum::SubsystemFault
        );
    }

    #[test]
    fn builds_xsd_valid_operator_notifications_and_sanitizes_visible_strings() {
        let mapper = UciMapper::test_fixture();
        let failed = mapper.build_service_failed_notification(
            "rf-fm-demod-skill",
            Some("exit code 137\nOOM killed\t🔥"),
        );
        let json = serde_json::to_value(&failed).expect("serialize OperatorNotification");

        let root = json.as_object().expect("JSON object root");
        assert_eq!(root.len(), 1);
        assert!(root.contains_key("OperatorNotification"));

        let data = &json["OperatorNotification"]["MessageData"];
        assert_eq!(data["Category"], "SYSTEM");
        assert_eq!(data["Severity"], "WARNING");
        assert!(Uuid::parse_str(data["OperatorNotificationID"]["UUID"].as_str().unwrap()).is_ok());

        let title = data["Title"].as_str().unwrap();
        let details = data["Details"].as_str().unwrap();
        assert!(is_valid_uci_visible_string(title, 256));
        assert!(is_valid_uci_visible_string(details, 1024));
        assert!(!details.contains('\n'));
        assert!(!details.contains('\t'));

        let round_trip: OperatorNotificationEnvelope =
            serde_json::from_value(json).expect("deserialize OperatorNotificationEnvelope");
        assert_eq!(round_trip, failed);

        let recovered = mapper.build_service_recovered_notification("rf-fm-demod-skill");
        assert_eq!(
            recovered.operator_notification.message_data.severity,
            NotificationSeverityEnum::Informational
        );
        assert_ne!(
            failed
                .operator_notification
                .message_data
                .operator_notification_id
                .uuid,
            recovered
                .operator_notification
                .message_data
                .operator_notification_id
                .uuid
        );

        let stale = mapper.build_service_status_stale_notification("rf-fm-demod-skill");
        assert_eq!(
            stale.operator_notification.message_data.severity,
            NotificationSeverityEnum::Warning
        );
        let stale_rec = mapper.build_service_status_recovered_notification("rf-fm-demod-skill");
        assert_eq!(
            stale_rec.operator_notification.message_data.severity,
            NotificationSeverityEnum::Informational
        );
    }

    #[test]
    fn validates_uci_identity_env_values_with_zero_defaults() {
        let missing_all = UciIdentityConfig::from_values(None, None, None, None).unwrap_err();
        for expected in [
            "NAMESPACE_UUID",
            "MISSION_NAME",
            "SYSTEM_NAME",
            "SERVICE_CONTROLLER_UCI_MODE",
        ] {
            assert!(
                missing_all.contains(expected),
                "expected '{expected}' in '{missing_all}'"
            );
        }

        let blank_err = UciIdentityConfig::from_values(
            Some(("NAMESPACE_UUID", "550e8400-e29b-41d4-a716-446655440000")),
            Some(("MISSION_NAME", "   ")),
            Some(("SYSTEM_NAME", "demo-sys")),
            Some(("SERVICE_CONTROLLER_UCI_MODE", "LIVE")),
        )
        .unwrap_err();
        assert!(blank_err.contains("MISSION_NAME"), "{blank_err}");

        let live = UciIdentityConfig::from_values(
            Some(("NAMESPACE_UUID", "550e8400-e29b-41d4-a716-446655440000")),
            Some(("MISSION_NAME", "demo-mission")),
            Some(("SYSTEM_NAME", "demo-sys")),
            Some(("SERVICE_CONTROLLER_UCI_MODE", "live")),
        )
        .unwrap();
        assert_eq!(live.mission_name, "demo-mission");
        assert_eq!(live.system_name, "demo-sys");
        assert_eq!(live.mode, MessageModeEnum::Live);

        assert!(
            UciIdentityConfig::from_values(
                Some(("NAMESPACE_UUID", "not-a-uuid")),
                Some(("MISSION_NAME", "demo-mission")),
                Some(("SYSTEM_NAME", "demo-sys")),
                Some(("SERVICE_CONTROLLER_UCI_MODE", "LIVE")),
            )
            .is_err()
        );
        assert!(
            UciIdentityConfig::from_values(
                Some(("NAMESPACE_UUID", "550e8400-e29b-41d4-a716-446655440000")),
                Some(("MISSION_NAME", "demo-mission")),
                Some(("SYSTEM_NAME", "demo-sys")),
                Some(("SERVICE_CONTROLLER_UCI_MODE", "INVALID")),
            )
            .is_err()
        );
    }
}
