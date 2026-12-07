//! Register records shared with the writer and fold, and the common register envelope.

use std::fmt;
use std::sync::Arc;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::directory::RegisterObjects;
use crate::{Condition, PutOutcome, Tag};


pub mod pool_domain;
pub mod census_fence;
pub mod masking_mark;
pub mod placed_reclaim;
pub mod fork_staging;
pub mod named;
pub mod deadline;
pub mod source_watch;
pub mod terminal;
pub mod suspension;
pub mod quarantine;
pub mod dropped;
pub mod parked_seal;
pub mod retry;
pub mod route;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;
#[cfg(test)]
const PROVISIONING_FORMAT: u32 = 2;
const SEAL_REGISTER_FORMAT: u32 = 2;

/// A database id: one history, never reused. The RTDB id `rtdb_log::log_address::db_ref` addresses Logkeeper by, as text in keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Db(pub uuid::Uuid);

impl fmt::Display for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0.simple()) }
}

/// A register as read, with the tag a CAS over it expects.
#[derive(Clone, Debug, PartialEq)]
pub struct Tagged<T> {
    pub value: T,
    pub tag: Tag,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    format: u32,
    value: T,
}

#[cfg(test)]
fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    encode_at(FORMAT, value)
}

pub fn encode_at<T: Serialize>(format: u32, value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Envelope { format, value }).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
}

#[cfg(test)]
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    decode_at(FORMAT, bytes)
}

pub fn decode_at<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let format: Format = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    if format.format != expected {
        return Err(Anomaly::incorrect("rtdb.directory/format-unsupported", format!("Register format {} is not readable here", format.format)));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    Ok(envelope.value)
}

pub fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A {what} cannot contain '/'")));
    }
    crate::directory::objects::check_component(value)
}

pub async fn read<T: DeserializeOwned>(store: &RegisterObjects, key: &str) -> Result<Option<Tagged<T>>> {
    read_at(store, key, FORMAT).await
}

pub async fn read_at<T: DeserializeOwned>(store: &RegisterObjects, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    match store.get_tagged(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode_at(format, &bytes)?, tag })),
    }
}

pub async fn cas<T: Serialize>(store: &RegisterObjects, key: &str, observed: Option<&Tag>, value: &T) -> Result<PutOutcome> {
    cas_at(store, key, observed, value, FORMAT).await
}

pub async fn cas_at<T: Serialize>(store: &RegisterObjects, key: &str, observed: Option<&Tag>, value: &T, format: u32) -> Result<PutOutcome> {
    let expect = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
    store.put_if(key, encode_at(format, value)?, expect).await
}

/// Every key under `prefix`, paging through the listing.
pub async fn list_all(store: &RegisterObjects, prefix: &str) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = store.list(prefix, after.as_deref(), 1_000).await?;
        let done = page.len() < 1_000;
        after = page.last().cloned();
        keys.extend(page);
        if done { return Ok(keys); }
    }
}

/// Shared records accessed by the cell, writer and fold.
#[derive(Clone)]
pub struct Registers {
    store: RegisterObjects,
}

impl Registers {
    pub fn new(store: Arc<dyn crate::ObjectStore>) -> Self { Self::on(RegisterObjects::new(store)) }

    pub fn on(store: RegisterObjects) -> Self { Self { store } }

    pub fn objects(&self) -> &RegisterObjects { &self.store }

    pub fn source_watches(&self) -> source_watch::SourceWatchRegisters<'_> {
        source_watch::SourceWatchRegisters { store: &self.store }
    }

    pub fn deadlines(&self) -> deadline::DeadlineRegisters<'_> {
        deadline::DeadlineRegisters { store: &self.store }
    }

    pub fn named_records(&self) -> named::NamedRegisters<'_> {
        named::NamedRegisters { store: &self.store }
    }

    pub fn masking_marks(&self) -> masking_mark::MaskingMarkRegisters<'_> {
        masking_mark::MaskingMarkRegisters { store: &self.store }
    }

    pub fn census_fences(&self) -> census_fence::CensusFenceRegisters<'_> {
        census_fence::CensusFenceRegisters { store: &self.store }
    }

    pub fn pool_domains(&self) -> pool_domain::PoolDomainRegisters<'_> {
        pool_domain::PoolDomainRegisters { store: &self.store }
    }

    pub fn terminals(&self) -> terminal::TerminalRegisters<'_> {
        terminal::TerminalRegisters { store: &self.store }
    }

    pub fn suspensions(&self) -> suspension::SuspensionRegisters<'_> {
        suspension::SuspensionRegisters { store: &self.store }
    }

    pub fn quarantines(&self) -> quarantine::QuarantineRegisters<'_> {
        quarantine::QuarantineRegisters { store: &self.store }
    }

    pub fn drops(&self) -> dropped::DropRegisters<'_> {
        dropped::DropRegisters { store: &self.store }
    }

    pub fn parked_seals(&self) -> parked_seal::ParkedSealRegisters<'_> {
        parked_seal::ParkedSealRegisters { store: &self.store }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_register_from_before_reserved_provisioning_is_refused() {
        let bytes = br#"{"format":1,"value":{"name":"orders"}}"#;
        assert_eq!(super::decode_at::<super::named::NamedRecord>(super::PROVISIONING_FORMAT, bytes).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    use super::*;
    use crate::directory::test_store::MemoryStore;

    pub(super) fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    pub(super) fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }
}
