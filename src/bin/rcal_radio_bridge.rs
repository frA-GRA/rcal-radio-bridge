//! Radio bridge binary: repeats messages between a udp "radio" link and a CAL transport.
//!

use std::collections::HashMap;
use std::sync::Arc;

use rcal::uci::{CalError, CalErrorKind, CalResult};
use rcal_radio_bridge::config::RadioBridgeConfig;
use rcal_radio_bridge::RadioBridgeService;

#[rcal_macros::rcal_main()]
async fn main() -> CalResult<()> {
    slog::info!(root_logger, "rcal_radio_bridge starting"; "config" => &config_path);

    let config = Arc::new(rcal_config);

    let radio_cfg: RadioBridgeConfig = config.get_extension("radio").map_err(|e| {
        CalError::new(
            CalErrorKind::InitializationFailure,
            format!("missing [radio] section in config: {e}"),
        )
    })?;

    let mut bus =
        match rcal::cal::get_cal("radio_bridge", None(), config.clone(), root_logger.clone()).await
        {
            Ok(b) => b,
            Err(e) => {
                slog::error!(root_logger, "fatal: failed to create ASB"; "error" => %e);
                std::process::exit(1);
            }
        };

    slog::info!(root_logger, "bridge config";
        "service" => &bridge_cfg.service,
        "transports" => format!("{:?}", &bridge_cfg.transports));

    let mut bridge = RadioBridgeService::new(
        "radio_bridge",
        bus,
        Arc::clone(&config),
        root_logger.clone(),
    );

    bridge.activate()?;

    tokio::signal::ctrl_c()
        .await
        .map_err(|e| CalError::new(CalErrorKind::InitializationFailure, e.to_string()))?;

    bridge.deactivate();
    slog::info!(root_logger, "cal_bridge stopped");
    Ok(())
}
