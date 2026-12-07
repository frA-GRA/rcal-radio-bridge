pub mod config;
pub mod radio;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use slog::{debug, error, info, warn, Logger};

use rcal::bridge::BridgeMsg;
use rcal::cal::{AbstractCal, AbstractWriter, TopicQos};
use rcal::calconfig::CalConfig;
use rcal::service::{AbstractService, AbstractServiceImpl};
use rcal::uci::CalMessage;

use config::RadioBridgeConfig;
use radio::{OutboundMessage, RadioBridge};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeErrorKind {
    InitializationFailure,
    ConfigError,
    OtherError,
}

impl std::fmt::Display for BridgeErrorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InitializationFailure => write!(f, "Radio Bridge initialization failure"),
            Self::ConfigError => write!(f, "Radio Bridge configuration error"),
            Self::OtherError => write!(f, "Other or unknown Radio Bridge failure"),
        }
    }
}

#[derive(Debug)]
pub struct BridgeError {
    kind: BridgeErrorKind,
    message: String,
    source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
}

impl BridgeError {
    pub fn new(kind: BridgeErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            source: None,
        }
    }

    pub fn with_source(
        kind: BridgeErrorKind,
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Returns the error classification.
    pub fn kind(&self) -> &BridgeErrorKind {
        &self.kind
    }

    /// Returns the human-readable error description.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<rcal::uci::CalError> for BridgeError {
    fn from(value: rcal::uci::CalError) -> Self {
        BridgeError::with_source(BridgeErrorKind::OtherError, "rcal error", value)
    }
}

impl std::fmt::Display for BridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.source {
            Some(src) => write!(f, "{}: {}\n  caused by: {src}", self.kind, self.message),
            None => write!(f, "{}: {}", self.kind, self.message),
        }
    }
}

impl std::error::Error for BridgeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|s| s as &(dyn std::error::Error + 'static))
    }
}

pub type BridgeResult<T> = Result<T, BridgeError>;

type SharedWriter = Arc<std::sync::Mutex<Box<dyn AbstractWriter<BridgeMsg>>>>;

/// Radio bridge service that forwards CAL messages over a reliable UDP link (ENet).
pub struct RadioBridgeService<A> {
    lifecycle: Arc<std::sync::Mutex<AbstractServiceImpl<A>>>,
    radio: Option<RadioBridge>,
    writers: HashMap<String, SharedWriter>,
    allowed_topics: HashSet<String>,
    logger: Logger,
    cancel_token: Option<tokio_util::sync::CancellationToken>,
    radio_thread_handle: Option<tokio::task::JoinHandle<()>>,
    inbound_task_handle: Option<tokio::task::JoinHandle<()>>,
}

impl<A: AbstractCal> RadioBridgeService<A> {
    /// Create a new radio bridge service.
    pub fn new(
        service_name: &str,
        cal: A,
        cal_config: Arc<CalConfig>,
        logger: Logger,
    ) -> BridgeResult<Self> {
        // Get radio bridge config from CALConfig extension
        let radio_config: RadioBridgeConfig =
            cal_config.get_extension("radio_bridge").unwrap_or_default();

        // Determine allowed topics from the service's [[service.topic]] config
        let allowed_topics: HashSet<String> = cal_config
            .get_service(service_name)
            .map(|svc| svc.topic.iter().map(|t| t.id.clone()).collect())
            .unwrap_or_default();

        if allowed_topics.is_empty() {
            return Err(BridgeError::new(
                BridgeErrorKind::ConfigError,
                "no topics configured, nothing to bridge",
            ));
        } else {
            info!(logger, "RadioBridge configured topics"; "topics" => ?allowed_topics);
        }

        let svc = AbstractServiceImpl::new(
            service_name,
            cal_config.system.id.clone(),
            vec![],
            cal,
            Arc::clone(&cal_config),
            logger.clone(),
        );

        let radio = RadioBridge::new(&radio_config, logger.clone())?;
        let outbound_tx = radio.outbound_sender();

        let service = Self {
            lifecycle: Arc::new(std::sync::Mutex::new(svc)),
            radio: Some(radio),
            writers: HashMap::new(),
            allowed_topics,
            logger: logger.clone(),
            cancel_token: None,
            radio_thread_handle: None,
            inbound_task_handle: None,
        };

        // Create BridgeMsg writers for each allowed topic
        let mut writers = HashMap::new();
        for topic in &service.allowed_topics {
            let mut lifecycle = service.lifecycle.lock().map_err(|_e| {
                BridgeError::new(BridgeErrorKind::OtherError, "Can't lock service.")
            })?;
            let writer = lifecycle
                .create_writer::<BridgeMsg>(
                    topic,
                    TopicQos {
                        reliability: rcal::cal::Reliability::Reliable,
                        ..Default::default()
                    },
                )
                .map_err(|e| {
                    BridgeError::with_source(
                        BridgeErrorKind::InitializationFailure,
                        format!("Failed to create writer for {topic}"),
                        e,
                    )
                })?;
            writers.insert(topic.clone(), Arc::new(std::sync::Mutex::new(writer)));
        }

        // Set up reader callbacks for each topic
        for topic in &service.allowed_topics {
            let outbound_tx = outbound_tx.clone();
            let topic_name = topic.clone();
            let outbound = OutboundMessage {
                topic: topic_name.clone(),
                message: BridgeMsg::cal_create(),
            };
            if let Err(e) = outbound_tx.blocking_send(outbound) {
                // Log but don't panic - channel might be full or closed
                error!(logger, "RadioBridge outbound channel error: {e}");
            }
        }
        Ok(service)
    }

    /// Activate the service (start inbound message processing).
    pub fn activate(&mut self) -> BridgeResult<()> {
        // Start inbound message processing task
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let token = cancel_token.clone();
        let logger = self.logger.clone();
        let inbound_rx = self
            .radio
            .as_mut()
            .unwrap()
            .take_inbound_receiver()
            .ok_or_else(|| {
                BridgeError::new(
                    BridgeErrorKind::InitializationFailure,
                    "Inbound receiver not available",
                )
            })?;

        // Start ENet host
        self.radio.as_mut().unwrap().start()?;

        // Start radio thread (blocking ENet event loop)
        let logger_clone = logger.clone();
        let mut radio = self.radio.take().ok_or_else(|| {
            BridgeError::new(BridgeErrorKind::InitializationFailure, "Radio not initialized")
        })?;
        self.radio_thread_handle = Some(tokio::task::spawn_blocking(move || {
            if let Err(e) = radio.run_event_loop() {
                error!(logger_clone, "Radio bridge event loop error"; "error" => %e);
            }
        }));

        // Clone (Arc pointers only) so the detached inbound task owns its data
        let writers = self.writers.clone();

        let externalizer = rcal::externalizer::ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .map_err(|e| {
                BridgeError::with_source(
                    BridgeErrorKind::OtherError,
                    "Can't initialize compressed exi",
                    e,
                )
            })?;

        let inbound_task_handle = tokio::spawn(async move {
            let mut inbound_rx = inbound_rx;
            loop {
                let msg = tokio::select! {
                    msg = inbound_rx.recv() => msg,
                    _ = token.cancelled() => break,
                };
                let Some(msg) = msg else { break };
                // Decode and write to local CAL
                match radio::decode_packet(&*externalizer, &msg.payload) {
                    Ok((topic, bridge_msg)) => {
                        if let Some(writer) = writers.get(&topic) {
                            let mut writer = writer.lock().unwrap();
                            if let Err(e) = writer.write(&bridge_msg) {
                                warn!(logger, "Failed to write inbound message"; "topic" => %topic, "error" => %e);
                            } else {
                                debug!(logger, "Bridged inbound message to local CAL"; "topic" => %topic);
                            }
                        } else {
                            debug!(logger, "Received message for non-configured topic, dropping"; "topic" => %topic);
                        }
                    }
                    Err(e) => {
                        warn!(logger, "Failed to decode inbound packet"; "error" => %e)
                    }
                }
            }
        });

        self.cancel_token = Some(cancel_token);
        self.inbound_task_handle = Some(inbound_task_handle);

        let mut lc = self.lifecycle.as_ref().lock().unwrap();
        lc.activate()?;
        Ok(())
    }

    /// Stop the service.
    pub async fn stop(&mut self) {
        if let Some(token) = self.cancel_token.take() {
            token.cancel();
        }
        if let Some(handle) = self.inbound_task_handle.take() {
            let _ = handle.await;
        }
    }

    /// Deactivate the service.
    pub fn deactivate(&mut self) -> BridgeResult<()> {
        // Stop radio thread by dropping the radio (ENet host will be dropped)
        self.radio = None;
        if let Some(handle) = self.radio_thread_handle.take() {
            // The radio thread runs an infinite loop; we can't easily stop it without a signal.
            // For now, just let it run until process exit.
            // In a real implementation, we'd add a shutdown channel.
            drop(handle);
        }

        self.lifecycle.lock().unwrap().deactivate()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_radio_bridge_config_default() {
        let config = RadioBridgeConfig::default();
        assert_eq!(config.bind, "0.0.0.0:7777");
        assert!(config.peers.is_empty());
    }

    #[test]
    fn test_topic_allowed() {
        let config = RadioBridgeConfig::default();
        let mut allowed = HashSet::new();
        allowed.insert("PositionReport".to_string());
        allowed.insert("SystemStatus".to_string());

        assert!(config.topic_allowed("PositionReport", &allowed));
        assert!(config.topic_allowed("SystemStatus", &allowed));
        assert!(!config.topic_allowed("NavigationReport", &allowed));
    }
}
