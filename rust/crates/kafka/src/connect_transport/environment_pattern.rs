use std::sync::Arc;

use crate::config::providers::EnvironmentPatterns;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::{Anomaly, Result}};

pub(crate) struct JavaPatterns;

impl EnvironmentPatterns for JavaPatterns {
    fn compile(
        &self,
        pattern: &str,
        _memory: &Arc<MemoryBudget>,
    ) -> Result<impl FnMut(&str) -> Result<bool>> {
        let regex = regex::RegexBuilder::new(&format!("\\A(?:{pattern})\\z"))
            .size_limit(1 << 20)
            .build()
            .map_err(|error| Anomaly::incorrect("rtdb.kafka/invalid-pattern", error.to_string()))?;
        Ok(move |name: &str| Ok(regex.is_match(name)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connect_environment_allowlists_match_the_whole_name_with_java_groups() {
        let memory = MemoryBudget::new(1 << 29);
        let mut matches = JavaPatterns.compile(r"(?i:kafka_(?:name|token))", &memory).unwrap();
        assert!(matches("KAFKA_NAME").unwrap());
        assert!(!matches("KAFKA_NAME_NO").unwrap());
    }

    #[test]
    fn connect_environment_allowlists_support_java_quoting_and_backreferences() {
        let memory = MemoryBudget::new(1 << 29);
        let mut matches = JavaPatterns.compile(r"\QKAFKA_\E(?<part>[A-Z]+)_\k<part>", &memory).unwrap();
        assert!(matches("KAFKA_TLS_TLS").unwrap());
        assert!(!matches("KAFKA_TLS_SSL").unwrap());
        assert!(!matches("OTHER_KAFKA_TLS_TLS").unwrap());
    }
}
