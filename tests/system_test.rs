//! System test: two RadioBridge instances exchanging a message over real
//! loopback UDP/ENet sockets.

use std::net::UdpSocket;
use std::time::{Duration, Instant};

use rcal::bridge::BridgeMsg;
use rcal::externalizer::ExternalizerBuilder;
use rcal_radio_bridge::config::RadioBridgeConfig;
use rcal_radio_bridge::radio::{OutboundMessage, RadioBridge};
use slog::{Discard, Logger};

fn test_logger() -> Logger {
    Logger::root(Discard, slog::o!())
}

/// Grab an ephemeral loopback port, then free it for the bridge to rebind.
fn free_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start_bridge(bind_port: u16, peer_port: u16) -> RadioBridge {
    let config = RadioBridgeConfig {
        bind: format!("127.0.0.1:{bind_port}"),
        peers: vec![format!("127.0.0.1:{peer_port}")],
    };
    let mut bridge = RadioBridge::new(&config, test_logger()).unwrap();
    bridge.start().unwrap();
    bridge
}

#[test]
fn test_two_instances_exchange_message() {
    let port_a = free_port();
    let port_b = free_port();

    let mut bridge_a = start_bridge(port_a, port_b);
    let mut bridge_b = start_bridge(port_b, port_a);

    let tx_a = bridge_a.outbound_sender();
    let mut rx_b = bridge_b.take_inbound_receiver().unwrap();

    std::thread::spawn(move || {
        let _ = bridge_a.run_event_loop();
    });
    std::thread::spawn(move || {
        let _ = bridge_b.run_event_loop();
    });

    // Give ENet time to complete the handshake before sending.
    std::thread::sleep(Duration::from_millis(300));

    let message = BridgeMsg(serde_json::json!({"greeting": "hello"}));
    tx_a.blocking_send(OutboundMessage {
        topic: "SystemTestTopic".to_string(),
        message,
    })
    .unwrap();

    let received = recv_with_timeout(&mut rx_b, Duration::from_secs(5))
        .expect("instance B never received the message sent by instance A");

    assert_eq!(received.topic, "SystemTestTopic");

    let ext = ExternalizerBuilder::new()
        .kind("xml")
        .chain("compression")
        .kind("compression")
        .chain("exi")
        .kind("exi")
        .build()
        .unwrap();
    let decoded: BridgeMsg =
        rcal::externalizer::read_from_bytes(&*ext, &received.payload).unwrap();
    assert_eq!(
        decoded.0,
        serde_json::json!({"greeting": {"$text": "hello"}})
    );
}

fn recv_with_timeout(
    rx: &mut tokio::sync::mpsc::Receiver<rcal_radio_bridge::radio::InboundMessage>,
    timeout: Duration,
) -> Option<rcal_radio_bridge::radio::InboundMessage> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match rx.try_recv() {
            Ok(msg) => return Some(msg),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return None,
        }
    }
    None
}
