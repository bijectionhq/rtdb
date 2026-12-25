//! The wire envelope and typed refusal for retired Cell orders.

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};


/// The original wire fields of a retired Cell order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionPayload {
    family: String,
    #[serde(with = "base64_payload")]
    payload: Vec<u8>,
}

impl ExtensionPayload {
    pub fn new(family: impl rtdb_value::error::Wording, payload: Vec<u8>) -> Self {
        Self { family: family.worded(), payload }
    }

    pub fn parts(&self) -> (&str, &[u8]) { (&self.family, &self.payload) }

    pub fn family(&self) -> &str { &self.family }
}

mod base64_payload {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        STANDARD.decode(encoded).map_err(D::Error::custom)
    }
}

pub fn unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::EXTENSION_UNSUPPORTED,
        "This installation does not serve the requested Cell extension")
}
