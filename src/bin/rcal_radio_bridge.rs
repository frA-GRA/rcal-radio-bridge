//! Radio bridge binary: repeats messages between a udp "radio" link and a CAL transport.
//!

use std::sync::Arc;

use rcal::uci::{CalError, CalErrorKind, CalResult};
use rcal_radio_bridge::config::RadioBridgeConfig;
use rcal_radio_bridge::RadioBridgeService;

#[rcal_macros::rcal_main()]
async fn main() -> CalResult<()> {
    slog::info!(root_logger, "rcal_radio_bridge starting"; "config" => &rcal_config_path);

    let config = Arc::new(rcal_config);

    let radio_cfg: RadioBridgeConfig = config.get_extension("radio_bridge").map_err(|e| {
        CalError::new(
            CalErrorKind::InitializationFailure,
            format!("missing [radio_bridge] section in config: {e}"),
        )
    })?;

    let bus =
        match rcal::cal::get_cal(
            "radio_bridge",
            None::<String>,
            config.clone(),
            root_logger.clone(),
        )
        .await
        {
            Ok(b) => b,
            Err(e) => {
                slog::error!(root_logger, "fatal: failed to create ASB"; "error" => %e);
                std::process::exit(1);
            }
        };

    slog::info!(root_logger, "bridge config";
        "bind" => &radio_cfg.bind,
        "peers" => format!("{:?}", &radio_cfg.peers));

    let mut bridge = RadioBridgeService::new(
        "RadioBridge",
        bus,
        Arc::clone(&config),
        root_logger.clone(),
    )
    .map_err(|e| CalError::new(CalErrorKind::InitializationFailure, e.to_string()))?;

    bridge
        .activate()
        .map_err(|e| CalError::new(CalErrorKind::InitializationFailure, e.to_string()))?;

    tokio::signal::ctrl_c()
        .await
        .map_err(|e| CalError::new(CalErrorKind::InitializationFailure, e.to_string()))?;

    if let Err(e) = bridge.deactivate() {
        slog::error!(root_logger, "error during shutdown"; "error" => %e);
    }
    slog::info!(root_logger, "cal_bridge stopped");
    Ok(())
}
