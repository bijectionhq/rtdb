use serde::{Deserialize, Serialize};

/// The durable journal identity and a route that was known to reach it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalEndpoint {
    pub address: String,
    pub journal: String,
}

impl JournalEndpoint {
    pub fn address(&self) -> &str { &self.address }
    pub fn journal(&self) -> &str { &self.journal }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_journal_endpoint_requires_its_identity() {
        let address = "127.0.0.1:7654";
        let journal = uuid::Uuid::new_v4().to_string();
        let endpoint = JournalEndpoint { address: address.into(), journal: journal.clone() };
        assert_eq!(serde_json::from_value::<JournalEndpoint>(serde_json::json!({ "address": address, "journal": journal })).unwrap(), endpoint);
        assert!(serde_json::from_value::<JournalEndpoint>(serde_json::json!(address)).is_err());
        assert!(serde_json::from_value::<JournalEndpoint>(serde_json::json!({ "address": address })).is_err());
    }
}

pub fn valid_journal_identity(journal: &str) -> bool {
    uuid::Uuid::try_parse(journal).is_ok_and(|id| !id.is_nil() && id.hyphenated().encode_lower(&mut uuid::Uuid::encode_buffer()) == journal)
}
