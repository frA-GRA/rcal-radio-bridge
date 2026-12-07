use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Radio bridge configuration from the `[radio_bridge]` section of CALConfig.toml.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct RadioBridgeConfig {
    /// Local bind address for the ENet host (e.g., "0.0.0.0:7777").
    #[serde(default = "default_bind")]
    pub bind: String,
    /// List of peer addresses to dial (e.g., ["gcs1:7777"]).
    #[serde(default)]
    pub peers: Vec<String>,
}

fn default_bind() -> String {
    "0.0.0.0:7777".to_string()
}

impl RadioBridgeConfig {
    /// Returns true if the given topic ID should be bridged.
    /// Since rcal requires every topic to be explicitly listed in [[service.topic]],
    /// this function simply checks if the topic is in the configured set.
    pub fn topic_allowed(&self, topic_id: &str, allowed_topics: &HashSet<String>) -> bool {
        allowed_topics.contains(topic_id)
    }
}
