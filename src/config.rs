use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Radio bridge configuration from the `[radio_bridge]` section of CALConfig.toml.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RadioBridgeConfig {
    /// Local bind address for the ENet host (e.g., "0.0.0.0:7777").
    #[serde(default = "default_bind")]
    pub bind: String,
    /// List of peer addresses to dial (e.g., ["gcs1:7777"]).
    #[serde(default)]
    pub peers: Vec<String>,
}

impl Default for RadioBridgeConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            peers: Vec::new(),
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deserialize_empty_uses_defaults() {
        let config: RadioBridgeConfig = toml::from_str("").unwrap();
        assert_eq!(config.bind, "0.0.0.0:7777");
        assert!(config.peers.is_empty());
    }

    #[test]
    fn test_deserialize_overrides() {
        let toml_str = r#"
            bind = "127.0.0.1:9999"
            peers = ["10.0.0.1:7777", "10.0.0.2:7777"]
        "#;
        let config: RadioBridgeConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.bind, "127.0.0.1:9999");
        assert_eq!(config.peers, vec!["10.0.0.1:7777", "10.0.0.2:7777"]);
    }

    #[test]
    fn test_topic_allowed_empty_set() {
        let config = RadioBridgeConfig::default();
        assert!(!config.topic_allowed("Anything", &HashSet::new()));
    }
}
