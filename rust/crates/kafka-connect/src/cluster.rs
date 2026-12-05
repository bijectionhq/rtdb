use std::{collections::BTreeMap, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaClusterConfig {
    pub bootstrap_servers: String,
    #[serde(default)]
    pub properties_map: BTreeMap<String, String>,
    pub properties_file: Option<PathBuf>,
    pub schema_registry_url: Option<String>,
}

impl std::fmt::Debug for KafkaClusterConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("KafkaClusterConfig").field("bootstrap_servers", &self.bootstrap_servers)
            .field("property_names", &self.properties_map.keys().collect::<Vec<_>>()).field("properties_file", &self.properties_file).finish_non_exhaustive()
    }
}

impl KafkaClusterConfig {
    pub fn new(bootstrap_servers: impl Into<String>) -> Self { Self { bootstrap_servers: bootstrap_servers.into(), properties_map: BTreeMap::new(), properties_file: None, schema_registry_url: None } }
}

#[cfg(test)]
#[test]
fn debug_output_only_contains_property_names() {
    let mut config = KafkaClusterConfig::new("base:9092");
    config.properties_map.insert("sasl.password".into(), "secret-map".into());
    let debug = format!("{config:?}");
    assert!(debug.contains("sasl.password"));
    assert!(!debug.contains("secret-map"));
}
