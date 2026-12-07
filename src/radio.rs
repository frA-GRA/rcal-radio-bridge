use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use rcal::bridge::BridgeMsg;
use rcal::externalizer::ExternalizerBuilder;
use rusty_enet::{Host, HostSettings, PeerID};
use slog::{error, info, warn, Logger};
use tokio::sync::mpsc;

type HostType = Host<std::net::UdpSocket>;

/// Maximum topic name length (u16 max, but we limit to something reasonable).
const MAX_TOPIC_LEN: usize = 65535;
/// Channel buffer size for async <-> ENet thread communication.
const CHANNEL_BUFFER: usize = 1024;
/// Reconnect backoff base delay.
const RECONNECT_BASE_DELAY: Duration = Duration::from_millis(500);
/// Maximum reconnect delay.
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(30);

/// Outbound message from CAL to radio thread.
pub struct OutboundMessage {
    pub topic: String,
    pub message: BridgeMsg,
}

/// Inbound message from radio thread to CAL.
pub struct InboundMessage {
    pub topic: String,
    pub payload: Vec<u8>,
}

/// Radio bridge transport manager.
pub struct RadioBridge {
    pub externalizer: Box<dyn rcal::externalizer::Externalizer>,
    pub bind_addr: SocketAddr,
    pub peers: Vec<SocketAddr>,
    pub logger: Logger,

    // ENet host (owned by radio thread)
    pub host: Option<HostType>,

    // Connected peers: peer_id -> (SocketAddr, last_seen)
    pub connected_peers: HashMap<PeerID, (SocketAddr, Instant)>,

    // Channels for async <-> radio thread communication
    pub outbound_tx: mpsc::Sender<OutboundMessage>,
    pub outbound_rx: Mutex<Option<mpsc::Receiver<OutboundMessage>>>,
    pub inbound_tx: mpsc::Sender<InboundMessage>,
    pub inbound_rx: Mutex<Option<mpsc::Receiver<InboundMessage>>>,
}

impl RadioBridge {
    /// Create a new radio bridge.
    pub fn new(
        config: &crate::config::RadioBridgeConfig,
        logger: Logger,
    ) -> rcal::uci::CalResult<Self> {
        let bind_addr: SocketAddr = config.bind.parse().map_err(|e| {
            rcal::uci::CalError::with_impl_source(
                rcal::uci::CalImplementationErrorKind::ConfigError,
                "Can't create radio bridge",
                e,
            )
        })?;

        let mut peers = Vec::new();
        for peer_str in &config.peers {
            let addr: SocketAddr = peer_str.parse().map_err(|e| {
                rcal::uci::CalError::with_impl_source(
                    rcal::uci::CalImplementationErrorKind::ConfigError,
                    "Can't create radio bridge",
                    e,
                )
            })?;
            peers.push(addr);
        }

        // Build externalizer chain: EXI -> gzip compression -> XML
        // Using ExternalizerBuilder: builder("exi").kind("exi").chain("gzip").kind("compression").build()
        // But we need the XML externalizer as the innermost.
        let externalizer = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .map_err(|e| {
                rcal::uci::CalError::new(rcal::uci::CalErrorKind::SerializationError, e.to_string())
            })?;

        let (outbound_tx, outbound_rx) = mpsc::channel(CHANNEL_BUFFER);
        let (inbound_tx, inbound_rx) = mpsc::channel(CHANNEL_BUFFER);

        Ok(Self {
            bind_addr,
            peers,
            externalizer,
            logger,
            host: None,
            connected_peers: HashMap::new(),
            outbound_tx,
            outbound_rx: Mutex::new(Some(outbound_rx)),
            inbound_tx,
            inbound_rx: Mutex::new(Some(inbound_rx)),
        })
    }

    /// Get the outbound sender for CAL reader callbacks.
    pub fn outbound_sender(&self) -> mpsc::Sender<OutboundMessage> {
        self.outbound_tx.clone()
    }

    /// Take the inbound receiver for the async task to drain.
    pub fn take_inbound_receiver(&self) -> Option<mpsc::Receiver<InboundMessage>> {
        self.inbound_rx.lock().ok()?.take()
    }

    /// Start the ENet host on a blocking thread.
    pub fn start(&mut self) -> rcal::uci::CalResult<()> {
        let settings = HostSettings {
            peer_limit: 32,
            channel_limit: 1,
            ..Default::default()
        };

        // Create UDP socket first
        let socket = UdpSocket::bind(self.bind_addr).map_err(|e| {
            rcal::uci::CalError::new(
                rcal::uci::CalErrorKind::ResourcesUnavailable,
                format!("Failed to bind UDP socket: {e}"),
            )
        })?;

        let host = HostType::new(socket, settings).map_err(|e| {
            rcal::uci::CalError::new(
                rcal::uci::CalErrorKind::ResourcesUnavailable,
                format!("ENet host creation failed: {e}"),
            )
        })?;

        info!(self.logger, "Radio bridge listening"; "bind" => %self.bind_addr);

        self.host = Some(host);

        // Dial static peers
        let peers: Vec<SocketAddr> = self.peers.clone();
        for peer_addr in &peers {
            self.dial_peer(*peer_addr)?;
        }

        Ok(())
    }

    /// Dial a peer with retry/backoff.
    fn dial_peer(&mut self, addr: SocketAddr) -> rcal::uci::CalResult<()> {
        match self.host.as_mut().unwrap().connect(addr, 0, 0) {
            Ok(_) => {
                info!(self.logger, "Dialing peer"; "peer" => %addr);
                Ok(())
            }
            Err(e) => {
                warn!(self.logger, "Failed to dial peer, will retry"; "peer" => %addr, "error" => %e);
                Err(rcal::uci::CalError::new(
                    rcal::uci::CalErrorKind::ResourcesUnavailable,
                    e.to_string(),
                ))
            }
        }
    }

    /// Run the ENet event loop (blocking, meant for spawn_blocking).
    pub fn run_event_loop(&mut self) -> rcal::uci::CalResult<()> {
        if self.host.is_none() {
            return Err(rcal::uci::CalError::new(
                rcal::uci::CalErrorKind::ImplementationError { kind: None },
                "ENet host not started",
            ));
        }

        let mut outbound_rx = self
            .outbound_rx
            .lock()
            .map_err(|_| {
                rcal::uci::CalError::new(
                    rcal::uci::CalErrorKind::ImplementationError { kind: None },
                    "Poisoned mutex",
                )
            })?
            .take()
            .ok_or_else(|| {
                rcal::uci::CalError::new(
                    rcal::uci::CalErrorKind::ImplementationError { kind: None },
                    "Outbound receiver already taken",
                )
            })?;

        let mut reconnect_timers: HashMap<SocketAddr, Instant> = HashMap::new();
        let mut reconnect_delays: HashMap<SocketAddr, Duration> = HashMap::new();

        // Initialize reconnect timers for static peers
        for peer in &self.peers {
            reconnect_delays.insert(*peer, RECONNECT_BASE_DELAY);
        }

        loop {
            // Poll ENet events
            let host = self.host.as_mut().unwrap();
            match host.service() {
                Ok(Some(event)) => match event {
                    rusty_enet::Event::Connect { peer, .. } => {
                        let addr = peer.address();
                        info!(self.logger, "Peer connected");
                        self.connected_peers
                            .insert(peer.id(), (addr.expect("Peer address"), Instant::now()));
                        reconnect_timers.remove(&addr.expect("Peer address"));
                        reconnect_delays.remove(&addr.expect("Peer address"));
                    }
                    rusty_enet::Event::Disconnect { peer, .. } => {
                        let addr = peer.address();
                        warn!(self.logger, "Peer disconnected");
                        self.connected_peers.remove(&peer.id());

                        // If this is a static peer, schedule reconnect
                        if self.peers.contains(&addr.expect("Peer address")) {
                            reconnect_timers.insert(
                                addr.expect("Peer address"),
                                Instant::now() + RECONNECT_BASE_DELAY,
                            );
                        }
                    }
                    rusty_enet::Event::Receive {
                        peer,
                        channel_id: _,
                        packet,
                    } => {
                        if let Some((_, last_seen)) = self.connected_peers.get_mut(&peer.id()) {
                            *last_seen = Instant::now();
                        }

                        // Decode wire frame: [u16 LE topic_len][topic UTF-8][payload]
                        let data = packet.data();
                        if data.len() < 2 {
                            warn!(self.logger, "Received packet too small for topic length"; "peer" => "unknown");
                            continue;
                        }
                        let topic_len = u16::from_le_bytes([data[0], data[1]]) as usize;
                        if data.len() < 2 + topic_len {
                            warn!(self.logger, "Received packet truncated"; "peer" => "unknown", "expected" => 2 + topic_len, "got" => data.len());
                            continue;
                        }
                        let topic_bytes = &data[2..2 + topic_len];
                        let topic = match String::from_utf8(topic_bytes.to_vec()) {
                            Ok(t) => t,
                            Err(e) => {
                                warn!(self.logger, "Invalid UTF-8 in topic name"; "peer" => "unknown", "error" => %e);
                                continue;
                            }
                        };
                        let payload = data[2 + topic_len..].to_vec();

                        // Send to async side
                        let inbound = InboundMessage { topic, payload };
                        if let Err(e) = self.inbound_tx.blocking_send(inbound) {
                            warn!(self.logger, "Failed to send inbound message to async task"; "error" => %e);
                        }
                    }
                },
                Ok(None) => {} // Timeout, no events
                Err(e) => {
                    error!(self.logger, "ENet service error"; "error" => %e);
                }
            }

            // Handle outbound messages from CAL
            while let Ok(msg) = outbound_rx.try_recv() {
                let host = self.host.as_mut().unwrap();
                if let Err(e) = Self::send_message(
                    host,
                    &self.connected_peers,
                    &*self.externalizer,
                    &self.logger,
                    &msg,
                ) {
                    warn!(self.logger, "Failed to send outbound message"; "error" => %e);
                }
            }

            // Handle reconnect timers
            let now = Instant::now();
            let mut peers_to_reconnect = Vec::new();
            for (peer_addr, timer) in reconnect_timers.iter() {
                if now >= *timer {
                    peers_to_reconnect.push(*peer_addr);
                }
            }
            for peer_addr in peers_to_reconnect {
                let delay = reconnect_delays
                    .get(&peer_addr)
                    .copied()
                    .unwrap_or(RECONNECT_BASE_DELAY);
                // Take host mutably for dial_peer
                if let Err(e) = self.dial_peer(peer_addr) {
                    warn!(self.logger, "Reconnect failed, will retry"; "peer" => %peer_addr, "error" => %e);
                    // Exponential backoff
                    let new_delay = (delay * 2).min(RECONNECT_MAX_DELAY);
                    reconnect_delays.insert(peer_addr, new_delay);
                    reconnect_timers.insert(peer_addr, now + new_delay);
                } else {
                    // Successfully initiated connection, remove from reconnect list
                    reconnect_timers.remove(&peer_addr);
                    reconnect_delays.remove(&peer_addr);
                }
            }
        }
    }

    /// Send a message to all connected peers.
    fn send_message(
        host: &mut HostType,
        connected_peers: &HashMap<PeerID, (SocketAddr, Instant)>,
        externalizer: &dyn rcal::externalizer::Externalizer,
        logger: &Logger,
        msg: &OutboundMessage,
    ) -> rcal::uci::CalResult<()> {
        // Encode: [u16 LE topic_len][topic UTF-8][EXI+gzip payload]
        let topic_bytes = msg.topic.as_bytes();
        if topic_bytes.len() > MAX_TOPIC_LEN {
            return Err(rcal::uci::CalError::new(
                rcal::uci::CalErrorKind::SerializationError,
                format!("Topic name too long: {}", msg.topic),
            ));
        }

        // Serialize BridgeMsg using externalizer chain
        let encoded = rcal::externalizer::write_to_bytes(externalizer, &msg.message, &msg.topic)
            .map_err(|e| {
                rcal::uci::CalError::new(rcal::uci::CalErrorKind::SerializationError, e.to_string())
            })?;

        // Build wire frame
        let mut frame = Vec::with_capacity(2 + topic_bytes.len() + encoded.len());
        frame.extend_from_slice(&(topic_bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(topic_bytes);
        frame.extend_from_slice(&encoded);

        // Send to all connected peers on channel 0 (reliable + sequenced)
        for peer_id in connected_peers.keys() {
            let packet = rusty_enet::Packet::reliable(&frame);
            if let Err(e) = host.peer_mut(*peer_id).send(0, &packet) {
                warn!(logger, "Failed to send packet to peer"; "error" => %e);
            }
        }

        Ok(())
    }
}

/// Decode an inbound ENet packet into topic and BridgeMsg.
pub fn decode_packet(
    externalizer: &dyn rcal::externalizer::Externalizer,
    data: &[u8],
) -> rcal::uci::CalResult<(String, BridgeMsg)> {
    if data.len() < 2 {
        return Err(rcal::uci::CalError::new(
            rcal::uci::CalErrorKind::SerializationError,
            "Packet too small for topic length",
        ));
    }
    let topic_len = u16::from_le_bytes([data[0], data[1]]) as usize;
    if data.len() < 2 + topic_len {
        return Err(rcal::uci::CalError::new(
            rcal::uci::CalErrorKind::SerializationError,
            "Packet truncated",
        ));
    }
    let topic_bytes = &data[2..2 + topic_len];
    let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|e| {
        rcal::uci::CalError::new(rcal::uci::CalErrorKind::SerializationError, e.to_string())
    })?;
    let payload = &data[2 + topic_len..];

    // Decode BridgeMsg using externalizer chain
    let msg =
        rcal::externalizer::read_from_bytes::<BridgeMsg>(externalizer, payload).map_err(|e| {
            rcal::uci::CalError::new(rcal::uci::CalErrorKind::SerializationError, e.to_string())
        })?;

    Ok((topic, msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcal::externalizer::ExternalizerBuilder;

    fn test_logger() -> Logger {
        Logger::root(slog::Discard, slog::o!())
    }

    #[test]
    fn test_decode_packet_too_small() {
        let ext = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .unwrap();
        assert!(decode_packet(&*ext, &[0u8]).is_err());
    }

    #[test]
    fn test_decode_packet_truncated_topic() {
        let ext = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .unwrap();
        // Claims a 10-byte topic but only provides 2.
        let data = [10u8, 0u8, b'a', b'b'];
        assert!(decode_packet(&*ext, &data).is_err());
    }

    #[test]
    fn test_decode_packet_invalid_utf8_topic() {
        let ext = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .unwrap();
        // topic_len = 2, topic bytes are invalid UTF-8.
        let data = [2u8, 0u8, 0xFFu8, 0xFEu8];
        assert!(decode_packet(&*ext, &data).is_err());
    }

    #[test]
    fn test_radio_bridge_new_invalid_bind_addr() {
        let config = crate::config::RadioBridgeConfig {
            bind: "not an address".to_string(),
            peers: vec![],
        };
        assert!(RadioBridge::new(&config, test_logger()).is_err());
    }

    #[test]
    fn test_radio_bridge_new_invalid_peer_addr() {
        let config = crate::config::RadioBridgeConfig {
            bind: "127.0.0.1:0".to_string(),
            peers: vec!["not an address".to_string()],
        };
        assert!(RadioBridge::new(&config, test_logger()).is_err());
    }

    #[test]
    fn test_take_inbound_receiver_once() {
        let config = crate::config::RadioBridgeConfig {
            bind: "127.0.0.1:0".to_string(),
            peers: vec![],
        };
        let bridge = RadioBridge::new(&config, test_logger()).unwrap();
        assert!(bridge.take_inbound_receiver().is_some());
        assert!(bridge.take_inbound_receiver().is_none());
    }

    #[test]
    fn test_externalizer_chain_build() {
        let ext = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build();
        assert!(ext.is_ok());
    }

    #[test]
    fn test_wire_framing_encode_decode() {
        let ext = ExternalizerBuilder::new()
            .kind("xml")
            .chain("compression")
            .kind("compression")
            .chain("exi")
            .kind("exi")
            .build()
            .unwrap();

        // BridgeMsg round-trips through untyped XML/EXI text nodes, so only string
        // fields survive with their original type (numbers come back as strings).
        let msg = BridgeMsg(serde_json::json!({"test": "value", "number": "42"}));
        let topic = "TestTopic";

        // Encode
        let encoded = rcal::externalizer::write_to_bytes(&*ext, &msg, topic).unwrap();

        // Build frame
        let topic_bytes = topic.as_bytes();
        let mut frame = Vec::with_capacity(2 + topic_bytes.len() + encoded.len());
        frame.extend_from_slice(&(topic_bytes.len() as u16).to_le_bytes());
        frame.extend_from_slice(topic_bytes);
        frame.extend_from_slice(&encoded);

        // Decode. quick_xml deserializes each leaf text node into {"$text": ...}
        // rather than a bare scalar, since the target is an untyped `Value`.
        let (decoded_topic, decoded_msg) = decode_packet(&*ext, &frame).unwrap();
        assert_eq!(decoded_topic, topic);
        assert_eq!(
            decoded_msg.0,
            serde_json::json!({"test": {"$text": "value"}, "number": {"$text": "42"}})
        );
    }
}
