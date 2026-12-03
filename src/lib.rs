pub mod config;
pub mod radio;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use slog::{debug, error, info, warn, Logger};

use rcal::bridge::BridgeMsg;
use rcal::service::AbstractServiceImpl;
use rcal::cal::{AbstractCal, AbstractWriter, TopicQos};
use rcal::calconfig::CalConfig;
use rcal::service::{AbstractService, ServiceLifecycleState};
use rcal::uci::{CalError, CalErrorKind, CalResult};

use config::RadioBridgeConfig;
use radio::{OutboundMessage, RadioBridge};

/// Radio bridge service that forwards CAL messages over a reliable UDP link (ENet).
pub struct RadioBridgeService {
    lifecycle: Box<dyn AbstractService>,
    lifecycle_state: ServiceLifecycleState,
    radio: Option<RadioBridge>,
    writers: HashMap<String, Box<dyn AbstractWriter<BridgeMsg>>>,
    allowed_topics: HashSet<String>,
    logger: Logger,
    cancel_token: Option<tokio_util::sync::CancellationToken>,
    radio_thread_handle: Option<std::thread::JoinHandle<()>>,
    inbound_task_handle: Option<tokio::task::JoinHandle<()>>,
}

impl RadioBridgeService {
    /// Create a new radio bridge service.
    pub fn new<A>(
        service_name: &str,
        cal: A,
        cal_config: Arc<CalConfig>,
        logger: Logger,
    ) -> CalResult<Self>
    where
        A: AbstractCal + 'static,
    {
        // Get radio bridge config from CALConfig extension
        let radio_config: RadioBridgeConfig = cal_config.get_extension("radio_bridge").unwrap_or_default();

        // Determine allowed topics from the service's [[service.topic]] config
        let allowed_topics: HashSet<String> = cal_config
            .get_service(service_name)
            .map(|svc| svc.topic.iter().map(|t| t.id.clone()).collect())
            .unwrap_or_default();

        if allowed_topics.is_empty() {
            warn!(logger, "RadioBridge: no topics configured in [[service.topic]], nothing will be bridged");
        } else {
            info!(logger, "RadioBridge configured topics"; "topics" => ?allowed_topics);
        }

        let mut svc = AbstractServiceImpl::new(
            service_name,
            cal_config.system.id.clone(),
            vec![],
            cal,
            Arc::clone(&cal_config),
            logger.clone(),
        );

        // Create BridgeMsg writers for each allowed topic
        let mut writers = HashMap::new();
        for topic in &allowed_topics {
            let writer = svc.create_writer::<BridgeMsg>(topic, TopicQos::default())
                .map_err(|e| CalError::new(CalErrorKind::ResourcesUnavailable, format!("Failed to create writer for {topic}: {e}")))?;
            writers.insert(topic.clone(), writer);
        }

        // Create BridgeMsg readers for each allowed topic
        // We'll set up the reader callbacks after creating the RadioBridge (for outbound channel)
        // Use the concrete AbstractServiceImpl type for the service implementation
        // We need it for creating readers, while lifecycle is the trait object
        
        let mut service = Self {
            lifecycle: Box::new(svc),
            lifecycle_state: ServiceLifecycleState::Inactive,
            radio: None,
            writers,
            allowed_topics,
            logger,
            cancel_token: None,
            radio_thread_handle: None,
            inbound_task_handle: None,
        };

        // Initialize RadioBridge
        let mut radio = RadioBridge::new(&radio_config, logger.clone())?;
        let outbound_tx = radio.outbound_sender();

        // Set up reader callbacks for each topic
        for topic in &service.allowed_topics {
            let outbound_tx = outbound_tx.clone();
            let topic_name = topic.clone();
                let outbound = OutboundMessage {
                    topic: topic_name.clone(),
                    message: rcal::bridge::BridgeMsg(msg.0.clone()),
                };
                if let Err(e) = outbound_tx.blocking_send(outbound) {
                    // Log but don't panic - channel might be full or closed
                    eprintln!("RadioBridge outbound channel error: {e}");
                }
            }
        }

        // Start ENet host
        radio.start()?;

        // Start radio thread (blocking ENet event loop)
        let logger_clone = logger.clone();
        let radio_thread_handle = std::thread::spawn(move || {
            if let Err(e) = radio.run_event_loop() {
                error!(logger_clone, "Radio bridge event loop error"; "error" => %e);
            }
        });

        service.radio = Some(radio);
        service.radio_thread_handle = Some(radio_thread_handle);

        Ok(service)
    }

    /// Activate the service (start inbound message processing).
    pub fn activate(&mut self) -> CalResult<()> {
        self.lifecycle_state = ServiceLifecycleState::Active;

        // Start inbound message processing task
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let token = cancel_token.clone();
        let logger = self.logger.clone();
        let mut radio = self.radio.take().ok_or_else(|| {
            CalError::new(CalErrorKind::ImplementationError { kind: None }, "RadioBridge not initialized")
        })?;
        let inbound_rx = radio.take_inbound_receiver().ok_or_else(|| {
            CalError::new(CalErrorKind::InternalError, "Inbound receiver not available")
        })?;
        let writers = self.writers.clone(); // clone the HashMap of writers
        let externalizer = radio.externalizer.clone(); // This won't work - need to rethink

        // We need to handle the externalizer differently. Let's re-add radio after getting what we need.
        // Actually, the externalizer is inside RadioBridge which we moved. Let's restructure.
        // For now, put radio back and handle differently.
        self.radio = Some(radio);

        // The inbound task needs access to the externalizer and writers.
        // We'll keep a reference to the radio in the service and access it from the task.
        // But the task runs async and we need the externalizer...
        // Let's clone the externalizer before moving radio.
        // Actually, Externalizer is not Clone. We need a different approach.

        // Better: keep the radio in the service, and the inbound task accesses it via a shared reference.
        // But the radio thread owns the RadioBridge. We need to share the externalizer.
        // Let's wrap the externalizer in Arc.

        // Re-architecting: extract externalizer before starting radio thread.
        // Actually, let's just get the externalizer from the radio before starting the thread.
        // But we already started the thread...

        // For now, let's use a simpler approach: the inbound task will use a separate externalizer
        // built the same way. Since the externalizer chain is deterministic, we can rebuild it.
        let externalizer = rcal::externalizer::ExternalizerBuilder::new()
            .kind("exi")
            .chain("gzip")
            .kind("compression")
            .build()
            .map_err(|e| CalError::new(CalErrorKind::SerializationError, e.to_string()))?;

        let inbound_task_handle = tokio::spawn(async move {
            let mut inbound_rx = inbound_rx;
            while let Some(msg) = inbound_rx.recv().await {
                token.cancelled().await;
                // Decode and write to local CAL
                match radio::decode_packet(&*externalizer, &msg.payload) {
                    Ok((topic, bridge_msg)) => {
                        if let Some(writer) = writers.get(&topic) {
                            if let Err(e) = writer.write(&Arc::new(bridge_msg)) {
                                warn!(logger, "Failed to write inbound message"; "topic" => %topic, "error" => %e);
                            } else {
                                debug!(logger, "Bridged inbound message to local CAL"; "topic" => %topic);
                            }
                        } else {
                            debug!(logger, "Received message for non-configured topic, dropping"; "topic" => %topic);
                        }
                    }
                    Err(e) => {
                        warn!(logger, "Failed to decode inbound packet"; "error" => %e);
                    }
                }
            }
        });

        self.cancel_token = Some(cancel_token);
        self.inbound_task_handle = Some(inbound_task_handle);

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
    pub fn deactivate(&mut self) -> CalResult<()> {
        self.lifecycle_state = ServiceLifecycleState::Inactive;

        // Stop radio thread by dropping the radio (ENet host will be dropped)
        self.radio = None;
        if let Some(handle) = self.radio_thread_handle.take() {
            // The radio thread runs an infinite loop; we can't easily stop it without a signal.
            // For now, just let it run until process exit.
            // In a real implementation, we'd add a shutdown channel.
            drop(handle);
        }

        Ok(())
    }
}

impl AbstractService for RadioBridgeService {
    fn system_id(&self) -> &str {
        self.lifecycle.system_id()
    }

    fn service_id(&self) -> &str {
        self.lifecycle.service_id()
    }

    fn subsystem_ids(&self) -> &[String] {
        self.lifecycle.subsystem_ids()
    }

    fn lifecycle_state(&self) -> ServiceLifecycleState {
        self.lifecycle.lifecycle_state()
    }

    fn activate(&mut self) -> CalResult<()> {
        self.lifecycle.activate()
    }

    fn deactivate(&mut self) -> CalResult<()> {
        self.lifecycle.deactivate()
    }

    fn reset(&mut self) -> CalResult<()> {
        self.lifecycle.reset()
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