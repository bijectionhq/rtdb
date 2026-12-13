//! Critical private Cell orders installed at process assembly.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Kind, Result, UnsupportedKind};
use serde::{Deserialize, Serialize};

use super::{desk::LifecycleVerb, seats::Seats};
use crate::{records::{ScopeRef, ServingScope}, seat::Seat};

/// An extension identity and the bytes interpreted only by its installed implementation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtensionPayload {
    family: String,
    #[serde(with = "base64_payload")]
    payload: Vec<u8>,
}

impl ExtensionPayload {
    pub fn new(family: impl Into<String>, payload: Vec<u8>) -> Self {
        Self { family: family.into(), payload }
    }

    pub fn parts(&self) -> (&str, &[u8]) { (&self.family, &self.payload) }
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
    Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(),
        "This installation does not serve the requested Cell extension")
}

/// Opens an opaque order at either end of the admitted act channel.
pub trait LifecycleExtension: Send + Sync {
    fn open(&self, order: &ExtensionPayload) -> Result<Box<dyn ExtensionOrder>>;
}

/// A passive, typed opening of an extension order.
#[async_trait]
pub trait ExtensionOrder: Send + Sync {
    fn verb(&self) -> LifecycleVerb;
    fn rebuilds(&self, db: Db) -> Option<Db>;
    fn canonical(&self) -> Result<ExtensionPayload>;
    fn validate(&self) -> Result<()>;
    async fn execute(&self, writer: ExtensionWriter<'_>) -> Result<ExtensionPayload>;
}

/// Access granted to an installed order for the duration of the database's writer turn.
pub struct ExtensionWriter<'a> {
    db: Db,
    seat: Arc<Seat>,
    seats: &'a Seats,
}

impl<'a> ExtensionWriter<'a> {
    pub(super) fn seated(db: Db, seats: &'a Seats) -> Result<Self> {
        Ok(Self { db, seat: seats.writer_for(db)?, seats })
    }

    pub fn db(&self) -> Db { self.db }

    pub fn writer(&self) -> &rtdb_writer::WriterHandle { self.seat.writer() }

    pub async fn scope(&self) -> Result<ServingScope> {
        let observed = self.seats.observe(self.db).await?
            .ok_or_else(|| rtdb_log::log_error(logkeeper_contract::Refusal::NotFound))?;
        Ok(ServingScope {
            r#ref: ScopeRef { database_id: self.db, writer_epoch: observed.writer_epoch },
            pool: self.seats.pool().clone(),
            cell: self.seats.cell().clone(),
        })
    }
}
