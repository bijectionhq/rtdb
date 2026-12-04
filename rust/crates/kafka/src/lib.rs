pub mod client;
pub mod config;
pub mod http_client;
pub mod tls;

pub use config::{KafkaClusterConfig, native_properties, parse_properties};

use std::collections::BTreeMap;

use rdkafka::ClientConfig;

pub fn client_config(properties: &BTreeMap<String, String>) -> ClientConfig {
    let mut config = ClientConfig::new();
    for (key, value) in properties { config.set(key, value); }
    config
}
