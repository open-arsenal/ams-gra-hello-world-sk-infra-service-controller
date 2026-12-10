//! Resilient dual-client Open Mission Systems (OMS) WebSocket Protocol (OWP) bridge for Sleet.
//!
//! Opens two independent [`sleet_client::CalClient`] connections when `SLEET_WS_URL` (or
//! `SERVICE_CONTROLLER_SLEET_WS_URL`) is configured:
//! - A **publisher** connection that publishes UCI v2.5 `ServiceStatus`, `SubsystemStatus`, and
//!   `OperatorNotification` messages.
//! - A **subscriber** connection that subscribes to `ServiceStatus` and `SubsystemStatus` topics
//!   and ingests external functional health into [`ServiceRegistry`] without mutating lifecycle
//!   supervision state.

use crate::config::first_non_empty_env;
use crate::health::{
    CONTROLLER_SERVICE_LABEL, CONTROLLER_SUBSYSTEM_LABEL, HealthEngine,
    OperatorNotificationEnvelope, SystemHealthState, UciIdentityConfig, UciMapper,
};
use crate::registry::{
    DEFAULT_FUNCTIONAL_STATUS_TTL_SECS, FunctionalStatusState, LifecycleEventScope,
    ServiceRegistry, ServiceState,
};
use serde::Deserialize;
use sleet_client::{CalClient, InitOptions};
use sleet_types::uci::v2_5::{ServiceStatusMt, SubsystemStatusMt};
use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, trace, warn};

/// Canonical Sleet OWP bus topic for UCI v2.5 `ServiceStatus` messages.
///
/// Sleet ACLs and HWSK services share the fixed `mission.*` topic namespace regardless of
/// `MISSION_NAME` (which configures UCI `MessageHeader.MissionID` and deterministic `UUIDv5`
/// identity derivation).
pub const TOPIC_SERVICE_STATUS: &str = "mission.service-status";
/// Canonical Sleet OWP bus topic for UCI v2.5 `SubsystemStatus` messages (fixed `mission.*` namespace).
pub const TOPIC_SUBSYSTEM_STATUS: &str = "mission.subsystem-status";
/// Canonical Sleet OWP bus topic for UCI v2.5 `OperatorNotification` messages (fixed `mission.*` namespace).
pub const TOPIC_OPERATOR_NOTIFICATION: &str = "mission.operator-notification";
/// Default periodic publication interval.
pub const DEFAULT_PUBLISH_INTERVAL: Duration = Duration::from_secs(5);

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const OWP_IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PENDING_NOTIFICATIONS: usize = 64;
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Validated configuration for the optional Sleet/OWP bridge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OmsBridgeConfig {
    /// Sleet OWP WebSocket URL (`ws://...`; plaintext transport only).
    pub sleet_ws_url: String,
    /// Periodic status publication interval.
    pub publish_interval: Duration,
    /// UCI v2.5 identity and header configuration.
    pub uci_identity: UciIdentityConfig,
}

impl OmsBridgeConfig {
    /// Load OWP bridge configuration from environment variables.
    ///
    /// Returns `Ok(None)` when neither `SERVICE_CONTROLLER_SLEET_WS_URL` nor `SLEET_WS_URL`
    /// is configured, leaving the bridge disabled as a clean no-op.
    pub fn from_env() -> Result<Option<Self>, String> {
        let Some((url_name, raw_url)) =
            first_non_empty_env(&["SERVICE_CONTROLLER_SLEET_WS_URL", "SLEET_WS_URL"])
        else {
            return Ok(None);
        };
        let interval_var = first_non_empty_env(&["SERVICE_CONTROLLER_OMS_PUBLISH_INTERVAL_SECS"]);

        let uci_identity = UciIdentityConfig::from_env()?;
        Self::from_values(
            (url_name, raw_url.as_str()),
            interval_var.as_ref().map(|(k, v)| (*k, v.as_str())),
            uci_identity,
        )
        .map(Some)
    }

    fn from_values(
        ws_url_var: (&str, &str),
        interval_var: Option<(&str, &str)>,
        uci_identity: UciIdentityConfig,
    ) -> Result<Self, String> {
        let (url_name, raw_url) = ws_url_var;
        let trimmed_url = raw_url.trim();
        if trimmed_url.starts_with("wss://") {
            return Err(format!(
                "Invalid {url_name} value '{raw_url}': 'wss://' is not supported (sleet-client uses plaintext 'ws://' transport; transport security is out-of-band)"
            ));
        }
        if !trimmed_url.starts_with("ws://") {
            return Err(format!(
                "Invalid {url_name} value '{raw_url}': expected a 'ws://' WebSocket URL"
            ));
        }

        let publish_interval = match interval_var {
            Some((var_name, val)) => {
                let secs = val.trim().parse::<u64>().map_err(|_| {
                    format!("Invalid {var_name} value '{val}': expected a positive integer")
                })?;
                if secs == 0 {
                    return Err(format!(
                        "Invalid {var_name} value '0': publish interval must be >= 1 second"
                    ));
                }
                Duration::from_secs(secs)
            }
            None => DEFAULT_PUBLISH_INTERVAL,
        };

        Ok(Self {
            sleet_ws_url: trimmed_url.to_owned(),
            publish_interval,
            uci_identity,
        })
    }
}

/// Outcome of processing a single inbound OWP `MSG` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundStatusOutcome {
    /// Payload matched a managed service and updated its `functional_status`.
    Ingested(String),
    /// Payload originated from `service-controller` itself and was skipped.
    IgnoredSelfEcho,
    /// Payload was valid UCI status for a service not managed by this controller.
    Unmatched,
    /// Payload could not be parsed as a supported UCI status envelope.
    IgnoredMalformed,
}

/// Running handle for the dual-client OWP bridge tasks.
pub struct OmsBridgeHandle {
    shutdown_tx: watch::Sender<bool>,
    publisher_task: JoinHandle<()>,
    subscriber_task: JoinHandle<()>,
}

impl OmsBridgeHandle {
    /// Signal both OWP bridge tasks to stop and wait briefly for graceful termination.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let mut pub_task = self.publisher_task;
        let mut sub_task = self.subscriber_task;

        if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, &mut pub_task)
            .await
            .is_err()
        {
            pub_task.abort();
        }
        if tokio::time::timeout(SHUTDOWN_DRAIN_TIMEOUT, &mut sub_task)
            .await
            .is_err()
        {
            sub_task.abort();
        }
    }
}

/// Dual-client Sleet/OWP bridge coordinator.
pub struct OmsBridge;

impl OmsBridge {
    /// Spawn independent OWP publisher and subscriber tasks for `service-controller`.
    #[must_use]
    pub fn spawn(
        config: OmsBridgeConfig,
        registry: Arc<ServiceRegistry>,
        health_engine: Arc<HealthEngine>,
    ) -> OmsBridgeHandle {
        let mapper = Arc::new(UciMapper::new(config.uci_identity.clone()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        info!(
            url = %config.sleet_ws_url,
            publish_interval_secs = config.publish_interval.as_secs(),
            mode = ?mapper.mode(),
            service_uuid = mapper.service_uuid(),
            subsystem_uuid = mapper.subsystem_uuid(),
            "Starting dual-client Sleet/OWP status bridge"
        );

        let pub_config = config.clone();
        let pub_registry = Arc::clone(&registry);
        let pub_health = Arc::clone(&health_engine);
        let pub_mapper = Arc::clone(&mapper);
        let pub_shutdown = shutdown_rx.clone();
        let publisher_task = tokio::spawn(async move {
            run_publisher_loop(
                pub_config,
                pub_registry,
                pub_health,
                pub_mapper,
                pub_shutdown,
            )
            .await;
        });

        let subscriber_task = tokio::spawn(async move {
            run_subscriber_loop(config, registry, health_engine, mapper, shutdown_rx).await;
        });

        OmsBridgeHandle {
            shutdown_tx,
            publisher_task,
            subscriber_task,
        }
    }
}

fn owp_init_options() -> InitOptions {
    InitOptions {
        verbose: true,
        ..InitOptions::default()
    }
}

async fn sleep_or_shutdown(duration: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        () = tokio::time::sleep(duration) => *shutdown_rx.borrow(),
        res = shutdown_rx.changed() => res.is_err() || *shutdown_rx.borrow(),
    }
}

fn collect_lifecycle_notifications(
    registry: &ServiceRegistry,
    mapper: &UciMapper,
    last_event_seq: &mut u64,
    failed_services: &mut HashSet<String>,
    pending_notifications: &mut VecDeque<OperatorNotificationEnvelope>,
) {
    for event in registry.lifecycle_events() {
        if event.sequence <= *last_event_seq {
            continue;
        }
        *last_event_seq = event.sequence;

        if event.scope != LifecycleEventScope::Service {
            continue;
        }
        let Some(ref svc_id) = event.service_id else {
            continue;
        };

        if event.new_state == ServiceState::Failed.as_str() {
            if failed_services.insert(svc_id.clone()) {
                enqueue_notification(
                    pending_notifications,
                    mapper.build_service_failed_notification(svc_id, Some(&event.cause)),
                );
            }
        } else if event.new_state == ServiceState::Ready.as_str() && failed_services.remove(svc_id)
        {
            enqueue_notification(
                pending_notifications,
                mapper.build_service_recovered_notification(svc_id),
            );
        }
    }
}

fn collect_stale_notifications(
    registry: &ServiceRegistry,
    mapper: &UciMapper,
    now: Instant,
    max_age: Duration,
    stale_services: &mut HashSet<String>,
    pending_notifications: &mut VecDeque<OperatorNotificationEnvelope>,
) {
    let snapshots = registry.map_services(|record| {
        record.definition.expects_oms_status().then(|| {
            (
                record.definition.id.clone(),
                matches!(record.state, ServiceState::Running | ServiceState::Ready),
                record.effective_functional_status(now, max_age),
            )
        })
    });

    let mut seen_ids = HashSet::new();
    for (svc_id, is_active, effective_status) in snapshots.into_iter().flatten() {
        seen_ids.insert(svc_id.clone());
        if !is_active {
            stale_services.remove(&svc_id);
            continue;
        }
        match effective_status {
            FunctionalStatusState::Stale => {
                if stale_services.insert(svc_id.clone()) {
                    enqueue_notification(
                        pending_notifications,
                        mapper.build_service_status_stale_notification(&svc_id),
                    );
                }
            }
            FunctionalStatusState::Nominal => {
                if stale_services.remove(&svc_id) {
                    enqueue_notification(
                        pending_notifications,
                        mapper.build_service_status_recovered_notification(&svc_id),
                    );
                }
            }
            FunctionalStatusState::Degraded
            | FunctionalStatusState::Failed
            | FunctionalStatusState::Unobserved => {}
        }
    }
    stale_services.retain(|id| seen_ids.contains(id));
}

fn enqueue_notification(
    queue: &mut VecDeque<OperatorNotificationEnvelope>,
    notification: OperatorNotificationEnvelope,
) {
    if queue.len() >= MAX_PENDING_NOTIFICATIONS {
        queue.pop_front();
    }
    queue.push_back(notification);
}

#[derive(Debug)]
enum PublishError {
    Timeout,
    Client(sleet_client::ClientError),
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => write!(
                f,
                "OWP operation timed out after {}s",
                OWP_IO_TIMEOUT.as_secs()
            ),
            Self::Client(err) => err.fmt(f),
        }
    }
}

async fn connect_with_timeout(url: &str) -> Result<CalClient, PublishError> {
    tokio::time::timeout(
        OWP_IO_TIMEOUT,
        CalClient::connect_with_options(url, CONTROLLER_SERVICE_LABEL, owp_init_options()),
    )
    .await
    .map_err(|_| PublishError::Timeout)?
    .map_err(PublishError::Client)
}

async fn subscribe_with_timeout(
    client: &mut CalClient,
    sid: &str,
    message_name: &str,
    topic: &str,
) -> Result<(), PublishError> {
    tokio::time::timeout(
        OWP_IO_TIMEOUT,
        client.subscribe(sid, message_name, topic, None),
    )
    .await
    .map_err(|_| PublishError::Timeout)?
    .map_err(PublishError::Client)
}

async fn publish_with_timeout<T: serde::Serialize + Sync>(
    client: &mut CalClient,
    topic: &str,
    payload: &T,
) -> Result<(), PublishError> {
    tokio::time::timeout(OWP_IO_TIMEOUT, client.publish(topic, payload))
        .await
        .map_err(|_| PublishError::Timeout)?
        .map_err(PublishError::Client)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatusPublishOutcome {
    Published,
    RejectedByServer,
}

async fn publish_status_pair(
    client: &mut CalClient,
    mapper: &UciMapper,
    health: SystemHealthState,
    uptime: Duration,
) -> Result<StatusPublishOutcome, PublishError> {
    let mut rejected = false;

    let service_status = mapper.build_service_status(health, uptime);
    match publish_with_timeout(client, TOPIC_SERVICE_STATUS, &service_status).await {
        Ok(()) => {}
        Err(PublishError::Client(sleet_client::ClientError::Server { error, details })) => {
            warn!(
                topic = TOPIC_SERVICE_STATUS,
                %error,
                details = ?details,
                "Sleet rejected ServiceStatus publication with -ERR; keeping connection open"
            );
            rejected = true;
        }
        Err(err) => return Err(err),
    }

    let subsystem_status = mapper.build_subsystem_status(health);
    match publish_with_timeout(client, TOPIC_SUBSYSTEM_STATUS, &subsystem_status).await {
        Ok(()) => {}
        Err(PublishError::Client(sleet_client::ClientError::Server { error, details })) => {
            warn!(
                topic = TOPIC_SUBSYSTEM_STATUS,
                %error,
                details = ?details,
                "Sleet rejected SubsystemStatus publication with -ERR; keeping connection open"
            );
            rejected = true;
        }
        Err(err) => return Err(err),
    }

    if rejected {
        Ok(StatusPublishOutcome::RejectedByServer)
    } else {
        Ok(StatusPublishOutcome::Published)
    }
}

async fn flush_notifications(
    client: &mut CalClient,
    pending_notifications: &mut VecDeque<OperatorNotificationEnvelope>,
) -> Result<(), PublishError> {
    while let Some(notification) = pending_notifications.front() {
        match publish_with_timeout(client, TOPIC_OPERATOR_NOTIFICATION, notification).await {
            Ok(()) => {
                pending_notifications.pop_front();
            }
            Err(PublishError::Client(sleet_client::ClientError::Server { error, details })) => {
                warn!(
                    topic = TOPIC_OPERATOR_NOTIFICATION,
                    %error,
                    details = ?details,
                    title = %notification.operator_notification.message_data.title,
                    "Sleet rejected operator notification with -ERR; dropping notification"
                );
                pending_notifications.pop_front();
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

enum SessionExit {
    Shutdown,
    Disconnected { published_any: bool },
}

struct PublisherState {
    last_event_seq: u64,
    failed_services: HashSet<String>,
    stale_services: HashSet<String>,
    pending_notifications: VecDeque<OperatorNotificationEnvelope>,
}

impl PublisherState {
    fn new() -> Self {
        Self {
            last_event_seq: 0,
            failed_services: HashSet::new(),
            stale_services: HashSet::new(),
            pending_notifications: VecDeque::new(),
        }
    }
}

fn mark_publication_degraded(registry: &ServiceRegistry, degraded: bool) {
    if registry.is_publication_degraded() != degraded {
        registry.set_publication_degraded(degraded);
        registry.update_controller_state();
    }
}

fn mark_subscription_degraded(registry: &ServiceRegistry, degraded: bool) {
    if registry.is_subscription_degraded() != degraded {
        registry.set_subscription_degraded(degraded);
        registry.update_controller_state();
    }
}

async fn run_publisher_session(
    client: &mut CalClient,
    publish_interval: Duration,
    registry: &ServiceRegistry,
    health_engine: &HealthEngine,
    mapper: &UciMapper,
    state: &mut PublisherState,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> SessionExit {
    let mut tick = tokio::time::interval(publish_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate tick; we force an initial publish explicitly below.
    tick.tick().await;

    let mut last_health: Option<SystemHealthState> = None;
    let mut force_status_publish = true;
    let mut published_any = false;

    loop {
        let notified = registry.state_notify().notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        collect_lifecycle_notifications(
            registry,
            mapper,
            &mut state.last_event_seq,
            &mut state.failed_services,
            &mut state.pending_notifications,
        );
        collect_stale_notifications(
            registry,
            mapper,
            Instant::now(),
            Duration::from_secs(DEFAULT_FUNCTIONAL_STATUS_TTL_SECS),
            &mut state.stale_services,
            &mut state.pending_notifications,
        );

        let current_health = health_engine.evaluate_health();
        let should_publish_status = force_status_publish || last_health != Some(current_health);

        let mut status_rejected = false;
        if should_publish_status {
            match publish_status_pair(client, mapper, current_health, registry.uptime()).await {
                Ok(StatusPublishOutcome::Published) => {
                    last_health = Some(current_health);
                    force_status_publish = false;
                }
                Ok(StatusPublishOutcome::RejectedByServer) => {
                    status_rejected = true;
                    mark_publication_degraded(registry, true);
                    last_health = Some(current_health);
                    force_status_publish = false;
                }
                Err(err) => {
                    mark_publication_degraded(registry, true);
                    warn!(error = %err, "OWP status publication failed; reconnecting");
                    return SessionExit::Disconnected { published_any };
                }
            }
        }

        let had_notifications = !state.pending_notifications.is_empty();
        if had_notifications
            && let Err(err) = flush_notifications(client, &mut state.pending_notifications).await
        {
            mark_publication_degraded(registry, true);
            warn!(error = %err, "OWP operator notification publication failed; reconnecting");
            return SessionExit::Disconnected { published_any };
        }

        if should_publish_status && !status_rejected {
            published_any = true;
            mark_publication_degraded(registry, false);
        } else if had_notifications {
            published_any = true;
        }

        tokio::select! {
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    return SessionExit::Shutdown;
                }
            }
            _ = tick.tick() => {
                force_status_publish = true;
            }
            () = &mut notified => {}
        }
    }
}

async fn run_publisher_loop(
    config: OmsBridgeConfig,
    registry: Arc<ServiceRegistry>,
    health_engine: Arc<HealthEngine>,
    mapper: Arc<UciMapper>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = INITIAL_BACKOFF;
    let mut state = PublisherState::new();

    while !*shutdown_rx.borrow() {
        let connect_res = tokio::select! {
            res = connect_with_timeout(&config.sleet_ws_url) => res,
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        };

        let mut client = match connect_res {
            Ok(client) => {
                info!(url = %config.sleet_ws_url, "OWP publisher connected to Sleet");
                client
            }
            Err(err) => {
                mark_publication_degraded(&registry, true);
                warn!(
                    url = %config.sleet_ws_url,
                    backoff_secs = backoff.as_secs(),
                    error = %err,
                    "OWP publisher failed to connect to Sleet; retrying with backoff"
                );
                if sleep_or_shutdown(backoff, &mut shutdown_rx).await {
                    break;
                }
                backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                continue;
            }
        };

        let session_started = Instant::now();
        match run_publisher_session(
            &mut client,
            config.publish_interval,
            &registry,
            &health_engine,
            &mapper,
            &mut state,
            &mut shutdown_rx,
        )
        .await
        {
            SessionExit::Shutdown => return,
            SessionExit::Disconnected { published_any } => {
                if published_any || session_started.elapsed() >= MAX_BACKOFF {
                    backoff = INITIAL_BACKOFF;
                }
            }
        }

        if sleep_or_shutdown(backoff, &mut shutdown_rx).await {
            break;
        }
        backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
    }

    debug!("OWP publisher task stopped");
}

async fn run_subscriber_session(
    client: &mut CalClient,
    registry: &ServiceRegistry,
    health_engine: &HealthEngine,
    mapper: &UciMapper,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        tokio::select! {
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    return true;
                }
            }
            msg_res = client.recv() => {
                match msg_res {
                    Ok(msg) => {
                        let _ = handle_inbound_owp_payload(
                            &msg.payload,
                            mapper,
                            registry,
                            health_engine,
                        );
                    }
                    Err(err) => {
                        mark_subscription_degraded(registry, true);
                        warn!(error = %err, "OWP subscriber receive loop ended; reconnecting");
                        return false;
                    }
                }
            }
        }
    }
}

async fn run_subscriber_loop(
    config: OmsBridgeConfig,
    registry: Arc<ServiceRegistry>,
    health_engine: Arc<HealthEngine>,
    mapper: Arc<UciMapper>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = INITIAL_BACKOFF;

    while !*shutdown_rx.borrow() {
        let connect_res = tokio::select! {
            res = connect_with_timeout(&config.sleet_ws_url) => res,
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        };

        let mut client = match connect_res {
            Ok(client) => client,
            Err(err) => {
                mark_subscription_degraded(&registry, true);
                warn!(
                    url = %config.sleet_ws_url,
                    backoff_secs = backoff.as_secs(),
                    error = %err,
                    "OWP subscriber failed to connect to Sleet; retrying with backoff"
                );
                if sleep_or_shutdown(backoff, &mut shutdown_rx).await {
                    break;
                }
                backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                continue;
            }
        };

        let sub_res = tokio::select! {
            res = async {
                subscribe_with_timeout(&mut client, "s1", "ServiceStatus", TOPIC_SERVICE_STATUS)
                    .await?;
                subscribe_with_timeout(
                    &mut client,
                    "s2",
                    "SubsystemStatus",
                    TOPIC_SUBSYSTEM_STATUS,
                )
                .await
            } => res,
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        };

        if let Err(err) = sub_res {
            mark_subscription_degraded(&registry, true);
            warn!(
                url = %config.sleet_ws_url,
                backoff_secs = backoff.as_secs(),
                error = %err,
                "OWP subscriber failed to subscribe to status topics; reconnecting"
            );
            if sleep_or_shutdown(backoff, &mut shutdown_rx).await {
                break;
            }
            backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
            continue;
        }

        mark_subscription_degraded(&registry, false);
        info!(
            url = %config.sleet_ws_url,
            "OWP subscriber connected and subscribed to ServiceStatus and SubsystemStatus"
        );
        let session_started = Instant::now();

        if run_subscriber_session(
            &mut client,
            &registry,
            &health_engine,
            &mapper,
            &mut shutdown_rx,
        )
        .await
        {
            return;
        }

        if session_started.elapsed() >= MAX_BACKOFF {
            backoff = INITIAL_BACKOFF;
        }

        if sleep_or_shutdown(backoff, &mut shutdown_rx).await {
            break;
        }
        backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
    }

    debug!("OWP subscriber task stopped");
}

#[derive(Deserialize)]
enum InboundEnvelope {
    ServiceStatus(Box<ServiceStatusMt>),
    SubsystemStatus(Box<SubsystemStatusMt>),
}

/// Ingest an inbound OWP `ServiceStatus` or `SubsystemStatus` JSON payload.
///
/// Skips self-echoes, resolves managed services via
/// [`crate::config::ServiceDefinition::effective_oms_service_id`], and updates
/// `ServiceRecord::functional_status` without mutating lifecycle state.
pub fn handle_inbound_owp_payload(
    payload: &str,
    mapper: &UciMapper,
    registry: &ServiceRegistry,
    health_engine: &HealthEngine,
) -> InboundStatusOutcome {
    match serde_json::from_str::<InboundEnvelope>(payload) {
        Ok(InboundEnvelope::ServiceStatus(status)) => {
            handle_inbound_service_status(&status, mapper, registry, health_engine)
        }
        Ok(InboundEnvelope::SubsystemStatus(status)) => {
            handle_inbound_subsystem_status(&status, mapper, registry, health_engine)
        }
        Err(_) => {
            debug!("Ignoring malformed or unsupported inbound OWP payload");
            InboundStatusOutcome::IgnoredMalformed
        }
    }
}

fn handle_inbound_service_status(
    status: &ServiceStatusMt,
    mapper: &UciMapper,
    registry: &ServiceRegistry,
    health_engine: &HealthEngine,
) -> InboundStatusOutcome {
    let header = &status.message_header;
    let data = &status.message_data;

    let is_self_echo = data
        .service_id
        .uuid
        .eq_ignore_ascii_case(mapper.service_uuid())
        || data.service_id.descriptive_label.as_deref() == Some(CONTROLLER_SERVICE_LABEL)
        || header.service_id.as_ref().is_some_and(|hdr_svc| {
            hdr_svc.uuid.eq_ignore_ascii_case(mapper.service_uuid())
                || hdr_svc.descriptive_label.as_deref() == Some(CONTROLLER_SERVICE_LABEL)
        });

    if is_self_echo {
        trace!("Skipping self-echoed UCI ServiceStatus message");
        return InboundStatusOutcome::IgnoredSelfEcho;
    }

    if let Some(candidate) = data.service_id.descriptive_label.as_deref()
        && let Some(matched_id) = registry.resolve_service_id_by_oms_id(candidate)
    {
        health_engine.ingest_uci_service_status(status, &matched_id);
        debug!(
            oms_service_id = candidate,
            service_id = %matched_id,
            service_state = ?data.service_state,
            "Ingested inbound UCI ServiceStatus into functional_status"
        );
        return InboundStatusOutcome::Ingested(matched_id);
    }

    trace!(
        label = ?data.service_id.descriptive_label,
        uuid = %data.service_id.uuid,
        "Ignoring inbound UCI ServiceStatus for unmanaged service"
    );
    InboundStatusOutcome::Unmatched
}

fn handle_inbound_subsystem_status(
    status: &SubsystemStatusMt,
    mapper: &UciMapper,
    registry: &ServiceRegistry,
    health_engine: &HealthEngine,
) -> InboundStatusOutcome {
    let header = &status.message_header;
    let data = &status.message_data;

    let is_self_echo = data
        .subsystem_id
        .uuid
        .eq_ignore_ascii_case(mapper.subsystem_uuid())
        || data.subsystem_id.descriptive_label.as_deref() == Some(CONTROLLER_SUBSYSTEM_LABEL)
        || header.service_id.as_ref().is_some_and(|hdr_svc| {
            hdr_svc.uuid.eq_ignore_ascii_case(mapper.service_uuid())
                || hdr_svc.descriptive_label.as_deref() == Some(CONTROLLER_SERVICE_LABEL)
        });

    if is_self_echo {
        trace!("Skipping self-echoed UCI SubsystemStatus message");
        return InboundStatusOutcome::IgnoredSelfEcho;
    }

    if let Some(candidate) = data.subsystem_id.descriptive_label.as_deref()
        && let Some(matched_id) = registry.resolve_service_id_by_oms_id(candidate)
    {
        health_engine.ingest_uci_subsystem_status(status, &matched_id);
        debug!(
            oms_service_id = candidate,
            service_id = %matched_id,
            subsystem_state = ?data.subsystem_state,
            "Ingested inbound UCI SubsystemStatus into functional_status"
        );
        return InboundStatusOutcome::Ingested(matched_id);
    }

    trace!(
        label = ?data.subsystem_id.descriptive_label,
        uuid = %data.subsystem_id.uuid,
        "Ignoring inbound UCI SubsystemStatus for unmanaged subsystem"
    );
    InboundStatusOutcome::Unmatched
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{InterfacesConfig, OmsInterfaceConfig, RuntimeType, ServiceDefinition};
    use crate::health::{ServiceStatusEnvelope, SubsystemStatusEnvelope};
    use futures_util::{SinkExt, StreamExt};
    use sleet_types::owp::{ClientOp, Identifiers, InfoPayload, parse};
    use sleet_types::uci::v2_5::{
        NotificationSeverityEnum, ServiceIdType, ServiceStateEnum, SubsystemIdType,
        SubsystemStateEnum,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{broadcast, mpsc};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
    use uuid::Uuid;

    struct MockOwpServer {
        ws_url: String,
        pub_rx: mpsc::UnboundedReceiver<(String, String)>,
        sub_ready_rx: mpsc::UnboundedReceiver<String>,
        inject_tx: mpsc::UnboundedSender<(String, String)>,
        reject_sub: Arc<AtomicBool>,
        reject_pub_service_status: Arc<AtomicBool>,
        connections: Arc<AtomicUsize>,
        task: JoinHandle<()>,
    }

    #[allow(clippy::result_large_err, clippy::unnecessary_wraps)]
    fn accept_owp_subprotocol(
        _req: &Request,
        mut resp: Response,
    ) -> Result<Response, ErrorResponse> {
        resp.headers_mut()
            .insert("Sec-WebSocket-Protocol", "owp".parse().unwrap());
        Ok(resp)
    }

    async fn handle_mock_owp_connection(
        stream: TcpStream,
        pub_tx: mpsc::UnboundedSender<(String, String)>,
        sub_ready_tx: mpsc::UnboundedSender<String>,
        mut bcast_rx: broadcast::Receiver<(String, String)>,
        reject_sub: Arc<AtomicBool>,
        reject_pub_service_status: Arc<AtomicBool>,
    ) {
        let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, accept_owp_subprotocol).await
        else {
            return;
        };

        let mut subscribed_sids: HashSet<String> = HashSet::new();

        loop {
            tokio::select! {
                inbound = ws.next() => {
                    let Some(Ok(Message::Text(text))) = inbound else {
                        break;
                    };
                    let Ok(op) = parse(&text) else {
                        break;
                    };
                    match op {
                        ClientOp::Init(init) => {
                            assert_eq!(init.service_id, CONTROLLER_SERVICE_LABEL);
                            let _ = ws.send(Message::Text("+OK".into())).await;
                            let info = InfoPayload {
                                version: "1.0".to_owned(),
                                server_id: "mock-sleet".to_owned(),
                                uuids: Identifiers {
                                    system: Uuid::new_v4().to_string(),
                                    service: Uuid::new_v4().to_string(),
                                    subsystem: None,
                                    capabilities: None,
                                    components: None,
                                },
                                system_label: "supercell".to_owned(),
                                connect_urls: None,
                            };
                            let info_frame =
                                format!("INFO {}", serde_json::to_string(&info).unwrap());
                            let _ = ws.send(Message::Text(info_frame.into())).await;
                        }
                        ClientOp::Pub { topic, payload } => {
                            if topic == TOPIC_SERVICE_STATUS
                                && reject_pub_service_status.load(Ordering::Relaxed)
                            {
                                let _ = ws
                                    .send(Message::Text(
                                        "-ERR Illegal-Operation topic denied".into(),
                                    ))
                                    .await;
                            } else {
                                let _ = ws.send(Message::Text("+OK".into())).await;
                                let _ = pub_tx.send((topic, payload));
                            }
                        }
                        ClientOp::Sub { sid, message_name, topic, .. } => {
                            if reject_sub.load(Ordering::Relaxed) {
                                let _ = ws
                                    .send(Message::Text(
                                        "-ERR Illegal-Operation subscription denied".into(),
                                    ))
                                    .await;
                            } else {
                                let _ = ws.send(Message::Text("+OK".into())).await;
                                subscribed_sids.insert(sid.clone());
                                let _ = sub_ready_tx.send(format!("{sid}:{message_name}:{topic}"));
                            }
                        }
                        ClientOp::Unsub { sid } => {
                            subscribed_sids.remove(&sid);
                            let _ = ws.send(Message::Text("+OK".into())).await;
                        }
                        _ => {}
                    }
                }
                routed = bcast_rx.recv() => {
                    if let Ok((sid, payload)) = routed
                        && subscribed_sids.contains(&sid)
                    {
                        let frame = format!("MSG {sid} {payload}");
                        if ws.send(Message::Text(frame.into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }

    async fn spawn_mock_owp_server() -> MockOwpServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let (pub_tx, pub_rx) = mpsc::unbounded_channel::<(String, String)>();
        let (sub_ready_tx, sub_ready_rx) = mpsc::unbounded_channel::<String>();
        let (inject_tx, mut inject_rx) = mpsc::unbounded_channel::<(String, String)>();
        let reject_sub = Arc::new(AtomicBool::new(false));
        let reject_pub_service_status = Arc::new(AtomicBool::new(false));
        let connections = Arc::new(AtomicUsize::new(0));

        let reject_sub_srv = Arc::clone(&reject_sub);
        let deny_service_status_pub = Arc::clone(&reject_pub_service_status);
        let connections_srv = Arc::clone(&connections);
        let task = tokio::spawn(async move {
            let (inject_broadcast_tx, _) = broadcast::channel::<(String, String)>(32);
            let fwd_tx = inject_broadcast_tx.clone();
            tokio::spawn(async move {
                while let Some(item) = inject_rx.recv().await {
                    let _ = fwd_tx.send(item);
                }
            });

            while let Ok((stream, _)) = listener.accept().await {
                connections_srv.fetch_add(1, Ordering::Relaxed);
                let pub_tx = pub_tx.clone();
                let sub_ready_tx = sub_ready_tx.clone();
                let bcast_rx = inject_broadcast_tx.subscribe();
                tokio::spawn(handle_mock_owp_connection(
                    stream,
                    pub_tx,
                    sub_ready_tx,
                    bcast_rx,
                    Arc::clone(&reject_sub_srv),
                    Arc::clone(&deny_service_status_pub),
                ));
            }
        });

        MockOwpServer {
            ws_url: format!("ws://{addr}"),
            pub_rx,
            sub_ready_rx,
            inject_tx,
            reject_sub,
            reject_pub_service_status,
            connections,
            task,
        }
    }

    async fn wait_for_notification_severity(
        pub_rx: &mut mpsc::UnboundedReceiver<(String, String)>,
        expected: NotificationSeverityEnum,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some((topic, payload))) =
                tokio::time::timeout(Duration::from_secs(2), pub_rx.recv()).await
                && topic == TOPIC_OPERATOR_NOTIFICATION
            {
                let notif: OperatorNotificationEnvelope = serde_json::from_str(&payload).unwrap();
                if notif.operator_notification.message_data.severity == expected {
                    return true;
                }
            }
        }
        false
    }

    fn test_service_def(id: &str, oms_opt_in: Option<(&str, &str)>) -> ServiceDefinition {
        ServiceDefinition {
            id: id.to_owned(),
            runtime: RuntimeType::Binary,
            reference: "/bin/true".to_owned(),
            interfaces: oms_opt_in.map(|(oms_id, msg_type)| InterfacesConfig {
                oms: Some(OmsInterfaceConfig {
                    protocol: Some("owp".to_owned()),
                    service_id: Some(oms_id.to_owned()),
                    publish: vec![msg_type.to_owned()],
                    subscribe: Vec::new(),
                }),
                mel: None,
            }),
            ..Default::default()
        }
    }

    fn foreign_service_status(label: &str, state: ServiceStateEnum) -> String {
        let mapper = UciMapper::test_fixture();
        let mut env =
            mapper.build_service_status(SystemHealthState::Healthy, Duration::from_secs(5));
        let foreign_uuid = Uuid::new_v4().to_string();
        let svc_id = ServiceIdType {
            uuid: foreign_uuid,
            descriptive_label: Some(label.to_owned()),
            service_version: None,
        };
        env.service_status.message_header.service_id = Some(svc_id.clone());
        env.service_status.message_data.service_id = svc_id;
        env.service_status.message_data.service_state = state;
        serde_json::to_string(&env).unwrap()
    }

    fn foreign_subsystem_status(
        sub_label: Option<&str>,
        hdr_svc_label: Option<&str>,
        state: SubsystemStateEnum,
    ) -> String {
        let mapper = UciMapper::test_fixture();
        let mut env = mapper.build_subsystem_status(SystemHealthState::Healthy);
        env.subsystem_status.message_header.service_id = hdr_svc_label.map(|lbl| ServiceIdType {
            uuid: Uuid::new_v4().to_string(),
            descriptive_label: Some(lbl.to_owned()),
            service_version: None,
        });
        env.subsystem_status.message_data.subsystem_id = SubsystemIdType {
            uuid: Uuid::new_v4().to_string(),
            descriptive_label: sub_label.map(str::to_owned),
        };
        env.subsystem_status.message_data.subsystem_state = state;
        serde_json::to_string(&env).unwrap()
    }

    #[test]
    fn validates_oms_bridge_config_values() {
        let cfg = OmsBridgeConfig::from_values(
            ("SLEET_WS_URL", "ws://127.0.0.1:8080/owp"),
            Some(("SERVICE_CONTROLLER_OMS_PUBLISH_INTERVAL_SECS", "10")),
            UciIdentityConfig::test_fixture(),
        )
        .unwrap();
        assert_eq!(cfg.sleet_ws_url, "ws://127.0.0.1:8080/owp");
        assert_eq!(cfg.publish_interval, Duration::from_secs(10));

        assert!(
            OmsBridgeConfig::from_values(
                ("SLEET_WS_URL", "http://127.0.0.1:8080"),
                None,
                UciIdentityConfig::test_fixture(),
            )
            .is_err()
        );
        let wss_err = OmsBridgeConfig::from_values(
            ("SLEET_WS_URL", "wss://127.0.0.1:21402"),
            None,
            UciIdentityConfig::test_fixture(),
        )
        .unwrap_err();
        assert!(wss_err.contains("wss://"), "{wss_err}");
        assert!(wss_err.contains("ws://"), "{wss_err}");
        assert!(
            OmsBridgeConfig::from_values(
                ("SLEET_WS_URL", "ws://127.0.0.1:8080"),
                Some(("SERVICE_CONTROLLER_OMS_PUBLISH_INTERVAL_SECS", "0")),
                UciIdentityConfig::test_fixture(),
            )
            .is_err()
        );
    }

    #[test]
    fn inbound_handler_skips_self_echo_and_ingests_managed_services_by_alias() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def(
            "rf-fm-demod-skill",
            Some(("rf-fm-demod", "ServiceStatus")),
        ));
        registry.register(test_service_def(
            "ir-search-and-track",
            Some(("ir-search-and-track", "SubsystemStatus")),
        ));
        registry.register(test_service_def("runtime-only", None));
        registry.record_start("rf-fm-demod-skill", "pid-1");
        registry.record_start("ir-search-and-track", "pid-2");
        registry.record_start("runtime-only", "pid-3");

        let engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let mapper = UciMapper::test_fixture();

        // Self-echo ServiceStatus & SubsystemStatus must be skipped
        let self_svc = serde_json::to_string(
            &mapper.build_service_status(SystemHealthState::Faulted, Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(
            handle_inbound_owp_payload(&self_svc, &mapper, &registry, &engine),
            InboundStatusOutcome::IgnoredSelfEcho
        );

        let self_sub =
            serde_json::to_string(&mapper.build_subsystem_status(SystemHealthState::Faulted))
                .unwrap();
        assert_eq!(
            handle_inbound_owp_payload(&self_sub, &mapper, &registry, &engine),
            InboundStatusOutcome::IgnoredSelfEcho
        );

        // Foreign ServiceStatus matching explicit OMS service_id updates functional_status without changing state
        let rf_degraded = foreign_service_status("rf-fm-demod", ServiceStateEnum::Degraded);
        assert_eq!(
            handle_inbound_owp_payload(&rf_degraded, &mapper, &registry, &engine),
            InboundStatusOutcome::Ingested("rf-fm-demod-skill".to_owned())
        );
        let rf_rec = registry.get_service("rf-fm-demod-skill").unwrap();
        assert_eq!(rf_rec.state, ServiceState::Ready);
        assert_eq!(
            rf_rec.functional_status.unwrap().state,
            FunctionalStatusState::Degraded
        );
        assert_eq!(engine.evaluate_health(), SystemHealthState::Degraded);

        // Foreign SubsystemStatus matching opted-in subsystem label updates functional_status
        let ir_off = foreign_subsystem_status(
            Some("ir-search-and-track"),
            Some("ir-search-and-track"),
            SubsystemStateEnum::Off,
        );
        assert_eq!(
            handle_inbound_owp_payload(&ir_off, &mapper, &registry, &engine),
            InboundStatusOutcome::Ingested("ir-search-and-track".to_owned())
        );
        let ir_rec = registry.get_service("ir-search-and-track").unwrap();
        assert_eq!(ir_rec.state, ServiceState::Ready);
        assert_eq!(
            ir_rec.functional_status.unwrap().state,
            FunctionalStatusState::Failed
        );
        assert_eq!(engine.evaluate_health(), SystemHealthState::Faulted);

        // Runtime-only (non-opted-in), unmanaged, and malformed payloads are ignored
        let rt_only = foreign_service_status("runtime-only", ServiceStateEnum::Inoperable);
        assert_eq!(
            handle_inbound_owp_payload(&rt_only, &mapper, &registry, &engine),
            InboundStatusOutcome::Unmatched
        );
        let unknown = foreign_service_status("unmanaged-svc", ServiceStateEnum::Normal);
        assert_eq!(
            handle_inbound_owp_payload(&unknown, &mapper, &registry, &engine),
            InboundStatusOutcome::Unmatched
        );
        assert_eq!(
            handle_inbound_owp_payload("not json", &mapper, &registry, &engine),
            InboundStatusOutcome::IgnoredMalformed
        );
    }

    #[test]
    fn inbound_service_status_requires_data_descriptive_label_without_header_fallback() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def(
            "rf-fm-demod-skill",
            Some(("rf-fm-demod", "ServiceStatus")),
        ));
        registry.record_start("rf-fm-demod-skill", "pid-1");

        let engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let mapper = UciMapper::test_fixture();

        // Missing data.ServiceID.DescriptiveLabel must NOT fall back to MessageHeader.ServiceID,
        // even when UUID and header label match.
        let matching_uuid = Uuid::new_v4().to_string();
        let mut env =
            mapper.build_service_status(SystemHealthState::Healthy, Duration::from_secs(5));
        env.service_status.message_header.service_id = Some(ServiceIdType {
            uuid: matching_uuid.clone(),
            descriptive_label: Some("rf-fm-demod".to_owned()),
            service_version: None,
        });
        env.service_status.message_data.service_id = ServiceIdType {
            uuid: matching_uuid,
            descriptive_label: None,
            service_version: None,
        };
        env.service_status.message_data.service_state = ServiceStateEnum::Degraded;
        let payload = serde_json::to_string(&env).unwrap();
        assert_eq!(
            handle_inbound_owp_payload(&payload, &mapper, &registry, &engine),
            InboundStatusOutcome::Unmatched
        );
        assert!(
            registry
                .get_service("rf-fm-demod-skill")
                .unwrap()
                .functional_status
                .is_none()
        );
    }

    #[test]
    fn inbound_subsystem_status_requires_explicit_subsystem_label() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def(
            "ir-search-and-track",
            Some(("ir-search-and-track", "SubsystemStatus")),
        ));
        registry.record_start("ir-search-and-track", "pid-2");

        let engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let mapper = UciMapper::test_fixture();

        // Unmanaged or missing SubsystemID.DescriptiveLabel must NOT fall back to header.ServiceID
        for sub_label in [Some("supercell.subsystem.unmanaged"), None] {
            let payload = foreign_subsystem_status(
                sub_label,
                Some("ir-search-and-track"),
                SubsystemStateEnum::Off,
            );
            assert_eq!(
                handle_inbound_owp_payload(&payload, &mapper, &registry, &engine),
                InboundStatusOutcome::Unmatched
            );
            assert!(
                registry
                    .get_service("ir-search-and-track")
                    .unwrap()
                    .functional_status
                    .is_none()
            );
        }
    }

    #[test]
    fn stale_oms_status_emits_deduplicated_notifications_and_skips_live_faults() {
        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def(
            "oms-svc",
            Some(("oms-svc", "ServiceStatus")),
        ));
        registry.register(test_service_def("rt-only", None));

        let t0 = Instant::now();
        let ttl = Duration::from_secs(60);
        let (g1, _) = registry.begin_launch("oms-svc", t0).unwrap();
        assert!(registry.record_start_for_generation("oms-svc", g1, "pid-1", t0));
        let (g2, _) = registry.begin_launch("rt-only", t0).unwrap();
        assert!(registry.record_start_for_generation("rt-only", g2, "pid-2", t0));

        let mapper = UciMapper::test_fixture();
        let mut stale = HashSet::new();
        let mut queue = VecDeque::new();
        let mut collect = |at: Instant, q: &mut VecDeque<OperatorNotificationEnvelope>| {
            collect_stale_notifications(&registry, &mapper, at, ttl, &mut stale, q);
        };

        // Live DEGRADED / INOPERABLE do not emit second-hand OperatorNotifications
        for (state, raw) in [
            (FunctionalStatusState::Degraded, "DEGRADED"),
            (FunctionalStatusState::Failed, "INOPERABLE"),
        ] {
            registry.record_functional_status("oms-svc", state, raw, None, t0);
            collect(t0 + Duration::from_secs(5), &mut queue);
            assert!(queue.is_empty());
        }

        // Entering Stale emits one deduplicated WARNING; recovery to Nominal emits one INFORMATIONAL
        registry.record_functional_status(
            "oms-svc",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            t0,
        );
        let t_stale = t0 + Duration::from_secs(61);
        collect(t_stale, &mut queue);
        collect(t_stale + Duration::from_secs(5), &mut queue);
        assert_eq!(queue.len(), 1);
        assert_eq!(
            queue
                .pop_front()
                .unwrap()
                .operator_notification
                .message_data
                .severity,
            NotificationSeverityEnum::Warning
        );

        let t_rec = t0 + Duration::from_secs(70);
        registry.record_functional_status(
            "oms-svc",
            FunctionalStatusState::Nominal,
            "NORMAL",
            None,
            t_rec,
        );
        collect(t_rec, &mut queue);
        collect(t_rec + Duration::from_secs(5), &mut queue);
        assert_eq!(queue.len(), 1);
        assert_eq!(
            queue
                .pop_front()
                .unwrap()
                .operator_notification
                .message_data
                .severity,
            NotificationSeverityEnum::Informational
        );

        // Leaving Running|Ready while stale clears tracking without emitting a false recovery alert
        let t_stale2 = t_rec + Duration::from_secs(61);
        collect(t_stale2, &mut queue);
        assert_eq!(queue.len(), 1);
        queue.clear();
        registry.record_failure("oms-svc", Some(1), Some("crashed".to_owned()));
        collect(t_stale2 + Duration::from_secs(1), &mut queue);
        assert!(queue.is_empty());
        assert!(stale.is_empty());
    }

    #[tokio::test]
    async fn flush_notifications_drops_poison_server_err_and_keeps_connection_open() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, mut accepted_rx) = mpsc::unbounded_channel::<String>();

        let server_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_hdr_async(stream, accept_owp_subprotocol)
                .await
                .unwrap();
            let mut pub_count = 0usize;
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let op = parse(&text).unwrap();
                match op {
                    ClientOp::Init(_) => {
                        let _ = ws.send(Message::Text("+OK".into())).await;
                        let info = InfoPayload {
                            version: "1.0".to_owned(),
                            server_id: "mock-sleet".to_owned(),
                            uuids: Identifiers {
                                system: Uuid::new_v4().to_string(),
                                service: Uuid::new_v4().to_string(),
                                subsystem: None,
                                capabilities: None,
                                components: None,
                            },
                            system_label: "supercell".to_owned(),
                            connect_urls: None,
                        };
                        let info_frame = format!("INFO {}", serde_json::to_string(&info).unwrap());
                        let _ = ws.send(Message::Text(info_frame.into())).await;
                    }
                    ClientOp::Pub { payload, .. } => {
                        pub_count += 1;
                        if pub_count == 1 {
                            let _ = ws
                                .send(Message::Text(
                                    "-ERR Invalid-Message poison notification".into(),
                                ))
                                .await;
                        } else {
                            let _ = ws.send(Message::Text("+OK".into())).await;
                            let _ = accepted_tx.send(payload);
                        }
                    }
                    _ => {}
                }
            }
        });

        let mut client = connect_with_timeout(&format!("ws://{addr}"))
            .await
            .expect("connect to mock OWP server");

        let mapper = UciMapper::test_fixture();
        let mut queue = VecDeque::new();
        queue.push_back(mapper.build_service_failed_notification("poison-svc", Some("bad")));
        queue.push_back(mapper.build_service_recovered_notification("healthy-svc"));

        flush_notifications(&mut client, &mut queue)
            .await
            .expect("poison -ERR should be popped without failing session");
        assert!(
            queue.is_empty(),
            "queue must be drained after dropping poison notification"
        );

        let delivered = tokio::time::timeout(Duration::from_secs(2), accepted_rx.recv())
            .await
            .expect("second notification timeout")
            .expect("second notification received");
        let parsed: OperatorNotificationEnvelope = serde_json::from_str(&delivered).unwrap();
        assert!(
            parsed
                .operator_notification
                .message_data
                .title
                .contains("healthy-svc")
        );

        server_task.abort();
    }

    #[tokio::test]
    async fn dual_client_bridge_publishes_subscribes_and_emits_operator_notifications() {
        let mut server = spawn_mock_owp_server().await;

        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def(
            "rf-fm-demod-skill",
            Some(("rf-fm-demod", "ServiceStatus")),
        ));
        registry.record_start("rf-fm-demod-skill", "pid-100");
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));

        let config = OmsBridgeConfig {
            sleet_ws_url: server.ws_url.clone(),
            publish_interval: Duration::from_secs(60),
            uci_identity: UciIdentityConfig::test_fixture(),
        };
        let handle = OmsBridge::spawn(config, Arc::clone(&registry), Arc::clone(&health_engine));

        // 1. Wait for both subscriptions on subscriber socket
        let mut subs = Vec::new();
        for _ in 0..2 {
            let sub = tokio::time::timeout(Duration::from_secs(5), server.sub_ready_rx.recv())
                .await
                .expect("subscription timeout")
                .expect("sub channel open");
            subs.push(sub);
        }
        assert!(subs.contains(&"s1:ServiceStatus:mission.service-status".to_owned()));
        assert!(subs.contains(&"s2:SubsystemStatus:mission.subsystem-status".to_owned()));

        // 2. Receive initial ServiceStatus + SubsystemStatus publications on publisher socket
        let (t1, p1) = tokio::time::timeout(Duration::from_secs(5), server.pub_rx.recv())
            .await
            .expect("initial service status timeout")
            .unwrap();
        assert_eq!(t1, TOPIC_SERVICE_STATUS);
        let svc_env: ServiceStatusEnvelope = serde_json::from_str(&p1).unwrap();
        assert_eq!(
            svc_env.service_status.message_data.service_state,
            ServiceStateEnum::Normal
        );

        let (t2, p2) = tokio::time::timeout(Duration::from_secs(5), server.pub_rx.recv())
            .await
            .expect("initial subsystem status timeout")
            .unwrap();
        assert_eq!(t2, TOPIC_SUBSYSTEM_STATUS);
        let sub_env: SubsystemStatusEnvelope = serde_json::from_str(&p2).unwrap();
        assert_eq!(
            sub_env.subsystem_status.message_data.subsystem_state,
            SubsystemStateEnum::Operate
        );

        // 3. Inject inbound DEGRADED ServiceStatus for rf-fm-demod; verify functional_status update
        //    AND immediate health-change republish without changing ServiceState::Ready
        let inbound_degraded = foreign_service_status("rf-fm-demod", ServiceStateEnum::Degraded);
        server
            .inject_tx
            .send(("s1".to_owned(), inbound_degraded))
            .unwrap();

        let (t3, p3) = tokio::time::timeout(Duration::from_secs(5), server.pub_rx.recv())
            .await
            .expect("republish service status on degraded timeout")
            .unwrap();
        assert_eq!(t3, TOPIC_SERVICE_STATUS);
        let deg_svc: ServiceStatusEnvelope = serde_json::from_str(&p3).unwrap();
        assert_eq!(
            deg_svc.service_status.message_data.service_state,
            ServiceStateEnum::Degraded
        );
        let _ = tokio::time::timeout(Duration::from_secs(5), server.pub_rx.recv())
            .await
            .expect("republish subsystem status timeout")
            .unwrap();
        assert_eq!(
            registry.get_service("rf-fm-demod-skill").unwrap().state,
            ServiceState::Ready
        );

        // 4. Trigger lifecycle failure -> expect WARNING OperatorNotification, then recovery -> INFORMATIONAL
        registry.record_failure(
            "rf-fm-demod-skill",
            Some(137),
            Some("process killed".to_owned()),
        );
        assert!(
            wait_for_notification_severity(&mut server.pub_rx, NotificationSeverityEnum::Warning)
                .await,
            "expected WARNING OperatorNotification on failure"
        );

        registry.record_start("rf-fm-demod-skill", "pid-200");
        assert!(
            wait_for_notification_severity(
                &mut server.pub_rx,
                NotificationSeverityEnum::Informational
            )
            .await,
            "expected INFORMATIONAL OperatorNotification on recovery"
        );

        handle.shutdown().await;
        server.task.abort();
    }

    async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        pred()
    }

    #[tokio::test]
    async fn subscriber_surfaces_degraded_health_on_sub_err_and_recovers() {
        use crate::health::ControllerStatusResponse;

        let server = spawn_mock_owp_server().await;
        server.reject_sub.store(true, Ordering::Relaxed);

        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def("worker-sub", None));
        registry.record_start("worker-sub", "pid-1");
        registry.update_controller_state();
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));

        let config = OmsBridgeConfig {
            sleet_ws_url: server.ws_url.clone(),
            publish_interval: Duration::from_secs(60),
            uci_identity: UciIdentityConfig::test_fixture(),
        };
        let handle = OmsBridge::spawn(config, Arc::clone(&registry), Arc::clone(&health_engine));

        assert!(
            wait_until(Duration::from_secs(5), || {
                registry.is_subscription_degraded()
            })
            .await
        );
        let now = Instant::now();
        assert_eq!(
            ControllerStatusResponse::from_registry(&registry, now, now).subscription_health,
            "degraded"
        );

        server.reject_sub.store(false, Ordering::Relaxed);
        assert!(
            wait_until(Duration::from_secs(5), || {
                !registry.is_subscription_degraded()
            })
            .await
        );
        assert_eq!(
            ControllerStatusResponse::from_registry(&registry, now, now).subscription_health,
            "nominal"
        );

        handle.shutdown().await;
        server.task.abort();
    }

    #[tokio::test]
    async fn publish_status_pair_handles_server_err_without_disconnecting_and_recovers() {
        let mut server = spawn_mock_owp_server().await;
        server
            .reject_pub_service_status
            .store(true, Ordering::Relaxed);

        let registry = Arc::new(ServiceRegistry::new());
        registry.register(test_service_def("worker-pub", None));
        registry.record_start("worker-pub", "pid-1");
        registry.update_controller_state();
        let health_engine = Arc::new(HealthEngine::new(Arc::clone(&registry)));
        let mapper = UciMapper::test_fixture();
        let mut state = PublisherState::new();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let mut client = connect_with_timeout(&server.ws_url)
            .await
            .expect("connect publisher");

        let reg_task = Arc::clone(&registry);
        let health_task = Arc::clone(&health_engine);
        let session_task = tokio::spawn(async move {
            run_publisher_session(
                &mut client,
                Duration::from_millis(100),
                &reg_task,
                &health_task,
                &mapper,
                &mut state,
                &mut shutdown_rx,
            )
            .await
        });

        let (first_topic, _) = tokio::time::timeout(Duration::from_secs(2), server.pub_rx.recv())
            .await
            .expect("subsystem status timeout")
            .expect("channel open");
        assert_eq!(first_topic, TOPIC_SUBSYSTEM_STATUS);
        assert!(
            wait_until(Duration::from_secs(2), || {
                registry.is_publication_degraded()
            })
            .await
        );
        assert_eq!(
            server.connections.load(Ordering::Relaxed),
            1,
            "server -ERR must not tear down and reconnect the WebSocket session"
        );

        server
            .reject_pub_service_status
            .store(false, Ordering::Relaxed);
        assert!(
            wait_until(Duration::from_secs(2), || {
                !registry.is_publication_degraded()
            })
            .await
        );
        assert_eq!(server.connections.load(Ordering::Relaxed), 1);

        let _ = shutdown_tx.send(true);
        let exit = tokio::time::timeout(Duration::from_secs(2), session_task)
            .await
            .expect("session shutdown timeout")
            .expect("session join");
        assert!(matches!(exit, SessionExit::Shutdown));

        server.task.abort();
    }
}
