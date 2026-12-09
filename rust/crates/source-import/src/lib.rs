//! Offline JVM/Connect configuration import tool (Pass F §1.9, §2, §3.5, M12, M13, I10-01,
//! I10-03, I10-36).
//!
//! Translates Java `.properties`, JAAS `sasl.jaas.config`, JKS/PKCS12 keystores, Kafka Connect
//! converters and SMTs, XTDB source protos, and `SimpleDateFormat` patterns into typed RTDB
//! credentials and bind specifications, or refuses with a structured [`ImportReport`].
//! The RTDB runtime parses NO Java configuration.

pub mod connect;
pub mod date_format;
pub mod java_keystore;
pub mod keystore;
pub mod properties;
pub mod errors;

use rtdb_source::{KafkaCredential, PgCredential};
use rtdb_source_state::{DecodeEnvironment, MapperSpec, RefusalPolicy, SourceKindId};
use serde::{Deserialize, Serialize};

/// One untranslatable configuration item recorded in an [`ImportReport`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefusalItem {
    pub field: String,
    pub reason: String,
    pub hint: Option<String>,
}

/// Refusal report returned when offline import cannot losslessly translate a JVM/Connect config.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    pub refusals: Vec<RefusalItem>,
}

impl ImportReport {
    pub fn push(&mut self, field: impl Into<String>, reason: impl Into<String>, hint: Option<String>) {
        self.refusals.push(RefusalItem {
            field: field.into(),
            reason: reason.into(),
            hint,
        });
    }

    pub fn is_empty(&self) -> bool {
        self.refusals.is_empty()
    }
}

/// Output of a successful offline import, ready to store in `SecretVault` and submit to `BindSource`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImportedBinding {
    pub kind: SourceKindId,
    pub settings: serde_json::Value,
    pub decode_env: DecodeEnvironment,
    pub mapper: MapperSpec,
    pub refusal_policy: RefusalPolicy,
    pub credential: ImportedCredential,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ImportedCredential {
    Postgres(PgCredential),
    Kafka(KafkaCredential),
}
