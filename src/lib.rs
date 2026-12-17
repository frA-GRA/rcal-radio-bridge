pub mod config;
pub mod radio;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use slog::{debug, error, info, warn, Logger};

use rcal::cal::{AbstractCal, TopicQos};
use rcal::calconfig::CalConfig;
use rcal::externalizer::{read_from_bytes, write_to_bytes, Externalizer, ExternalizerBuilder};
use rcal::service::{AbstractService, AbstractServiceImpl};
use rcal::uci::types::*;

use config::RadioBridgeConfig;
use radio::{OutboundMessage, RadioBridge};

/// Build the externalizer used for the ENet "radio" links between radio bridge
/// instances. The chain is `exi(compression(xml))`: XML serializes the concrete
/// UCI message, gzip compresses it, and EXI encodes the result for the wire.
/// Both ends of a radio link use this identical chain so messages round-trip.
fn radio_externalizer() -> rcal::uci::CalResult<Box<dyn Externalizer>> {
    ExternalizerBuilder::new()
        .kind("xml")
        .chain("compression")
        .kind("compression")
        .chain("exi")
        .kind("exi")
        .build()
}

/// Build a fresh externalizer instance. Each closure/task gets its own copy
/// because `Externalizer` is `Send + Sync` but not `Clone`.
fn ext() -> Box<dyn Externalizer> {
    radio_externalizer().expect("radio externalizer builds")
}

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

    pub fn kind(&self) -> &BridgeErrorKind {
        &self.kind
    }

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

/// Type-erased per-topic DDS writer: deserializes incoming ENet bytes as the
/// topic's concrete message type, then writes to the local CAL transport
/// (DDS, whose serialization is handled by dust_dds using the externalizer
/// configured in CalConfig.toml).
type SharedWriter = Arc<Mutex<Box<dyn Fn(&[u8]) + Send + Sync>>>;

pub struct RadioBridgeService<A> {
    lifecycle: Arc<Mutex<AbstractServiceImpl<A>>>,
    writers: HashMap<String, SharedWriter>,
    allowed_topics: HashSet<String>,
    logger: Logger,
    radio: Option<RadioBridge>,
    outbound_tx: tokio::sync::mpsc::Sender<OutboundMessage>,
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
        let lifecycle = Arc::new(Mutex::new(svc));

        let radio = RadioBridge::new(&radio_config, logger.clone())?;
        // Use RadioBridge's own outbound_tx so that the ENet event loop
        // (run_event_loop, which reads from radio.outbound_rx) can forward
        // DDS reader messages over the radio link. Creating a separate channel
        // here would orphan the messages: nothing reads from _outbound_rx.
        let outbound_tx = radio.outbound_tx.clone();

        let mut writers: HashMap<String, SharedWriter> = HashMap::new();

        // Register readers first, then writers. dust_dds only matches writers
        // with readers at writer creation time (process_discovered_readers);
        // it never re-matches when a new reader is discovered later. Creating
        // all readers before any writer ensures each writer sees all remote
        // readers when it is created. A short delay between passes lets SEDP
        // reader announcements propagate across the network.
        macro_rules! reg_reader {
            ($ty:ty, $topic:expr) => {{
                let log_writer = logger.clone();
                let tx = outbound_tx.clone();
                if let Err(e) = lifecycle.lock().unwrap().create_reader::<$ty, _>(
                    $topic,
                    TopicQos::default(),
                    move |msg, topic| {
                        let Ok(bytes) = write_to_bytes(&*ext(), &**msg, topic) else {
                            return;
                        };
                        // NOTE: tx.send() is async and must be awaited. The reader
                        // callback is sync, so use try_send() (non-blocking) to
                        // enqueue the message for the ENet event loop to forward.
                        let _ = tx.try_send(OutboundMessage {
                            topic: topic.to_string(),
                            payload: bytes,
                        });
                    },
                ) {
                    warn!(
                        log_writer,
                        "create_reader failed";
                        "topic" => $topic,
                        "error" => %e
                    );
                }}
            };
        }

        macro_rules! reg_writer {
            ($ty:ty, $topic:expr) => {{
                let log_writer = logger.clone();
                let mut lc = lifecycle.lock().unwrap();
                let writer = lc
                    .create_writer::<$ty>($topic, TopicQos::default())
                    .map_err(|e| {
                        BridgeError::with_source(
                            BridgeErrorKind::InitializationFailure,
                            format!("Failed to create writer for {}", $topic),
                            e,
                        )
                    })?;
                let writer = Arc::new(Mutex::new(writer));
                writers.insert(
                    $topic.to_string(),
                    Arc::new(Mutex::new(Box::new(move |payload: &[u8]| {
                        let Ok(msg) = read_from_bytes::<$ty>(&*ext(), payload) else {
                            return;
                        };
                        let mut w = writer.lock().unwrap();
                        if let Err(e) = w.write(&msg) {
                            warn!(
                                log_writer,
                                "Failed to write inbound message";
                                "topic" => $topic,
                                "error" => %e
                            );
                        }
                    }))),
                );
            }};
        }


        // Pass 1: create all readers.
        reg_reader!(PositionReport_, "PositionReport");
        reg_reader!(SystemStatus_, "SystemStatus");
        reg_reader!(NavigationReport_, "NavigationReport");
        reg_reader!(FlightCapabilityStatus_, "FlightCapabilityStatus");
        reg_reader!(FlightActivity_, "FlightActivity");
        reg_reader!(SubsystemStatus_, "SubsystemStatus");
        reg_reader!(ServiceStatus_, "ServiceStatus");

        // Let SEDP reader announcements propagate before creating writers.
        // 15s gives remote participants (e.g. oms_ingest) ample time to create
        // their readers and announce them via SEDP. Without this, writers may be
        // created before remote readers are discovered, and dust_dds never
        // re-matches writers with readers discovered after writer creation.
        std::thread::sleep(std::time::Duration::from_secs(15));

        // Pass 2: create all writers.
        reg_writer!(PositionReport_, "PositionReport");
        reg_writer!(SystemStatus_, "SystemStatus");
        reg_writer!(NavigationReport_, "NavigationReport");
        reg_writer!(FlightCapabilityStatus_, "FlightCapabilityStatus");
        reg_writer!(FlightActivity_, "FlightActivity");
        reg_writer!(SubsystemStatus_, "SubsystemStatus");
        reg_writer!(ServiceStatus_, "ServiceStatus");

        Ok(Self {
            lifecycle,
            radio: Some(radio),
            writers,
            allowed_topics,
            logger,
            outbound_tx,
            cancel_token: None,
            radio_thread_handle: None,
            inbound_task_handle: None,
        })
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

        // Clone writers for the detached inbound task
        let writers = self.writers.clone();

        let inbound_task_handle = tokio::spawn(async move {
            let mut inbound_rx = inbound_rx;
            loop {
                let msg = tokio::select! {
                    msg = inbound_rx.recv() => msg,
                    _ = token.cancelled() => break,
                };
                let Some(msg) = msg else { break };
                // The radio thread already split the wire frame into topic and
                // payload in InboundMessage. Use them directly instead of
                // re-parsing with decode_packet (which expects the full wire
                // frame [u16 LE topic_len][topic UTF-8][payload]).
                if let Some(writer) = writers.get(&msg.topic) {
                    let writer = writer.lock().unwrap();
                    writer(&msg.payload);
                } else {
                    debug!(logger, "Received message for non-configured topic, dropping"; "topic" => %msg.topic);
                }
            }
        });

        self.cancel_token = Some(cancel_token);
        self.inbound_task_handle = Some(inbound_task_handle);

        self.lifecycle.lock().unwrap().activate()?;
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
