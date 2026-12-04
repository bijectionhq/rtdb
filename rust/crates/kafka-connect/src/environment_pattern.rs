use std::sync::Arc;

use rtdb_expr::JavaFullMatcher;
use rtdb_java_date::java_text::JavaText;
use rtdb_kafka::config::providers::EnvironmentPatterns;
use rtdb_types::{MemoryBudget, Result};

pub(crate) struct JavaPatterns;

impl EnvironmentPatterns for JavaPatterns {
    fn compile(
        &self,
        pattern: &str,
        memory: &Arc<MemoryBudget>,
    ) -> Result<impl FnMut(&str) -> Result<bool>> {
        let mut matcher = JavaFullMatcher::compile(JavaText::from_utf8(pattern), memory)?;
        Ok(move |name: &str| matcher.matches(JavaText::from_utf8(name)))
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
}
