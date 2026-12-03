use serde::{Deserialize, Serialize};

/// The durable log identity and a route that was known to reach it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogEndpoint {
    pub address: String,
    pub db_log: String,
}

impl LogEndpoint {
    pub fn address(&self) -> &str { &self.address }
    pub fn db_log(&self) -> &str { &self.db_log }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_log_endpoint_requires_its_identity() {
        let address = "127.0.0.1:7654";
        let db_log = uuid::Uuid::new_v4().to_string();
        let endpoint = LogEndpoint { address: address.into(), db_log: db_log.clone() };
        assert_eq!(serde_json::from_value::<LogEndpoint>(serde_json::json!({ "address": address, "log": db_log })).unwrap(), endpoint);
        assert!(serde_json::from_value::<LogEndpoint>(serde_json::json!(address)).is_err());
        assert!(serde_json::from_value::<LogEndpoint>(serde_json::json!({ "address": address })).is_err());
    }
}

pub fn valid_log_identity(db_log: &str) -> bool {
    uuid::Uuid::try_parse(db_log).is_ok_and(|id| !id.is_nil() && id.hyphenated().encode_lower(&mut uuid::Uuid::encode_buffer()) == db_log)
}
