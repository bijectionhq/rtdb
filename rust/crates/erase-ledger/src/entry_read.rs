//! Entry reads fenced on both sides by the retirement frontier.

use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::{ledger_storage::{Entry, decode_entry, entry_key}, retirement};

pub async fn entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Entry> {
    if let Some(entry) = written_entry(store, domain, issuer, position).await? {
        return Ok(entry);
    }
    Err(rtdb_unit_contract::error::Error::MissingObject(entry_key(domain, issuer, position)?.to_string()).into())
}

/// `issuer`'s entry at `position`, where it is written yet.
pub async fn written_entry(store: &UnitStore, domain: &str, issuer: Uuid, position: u64) -> Result<Option<Entry>> {
    retirement::require_entry(store, domain, issuer, position).await?;
    let read = store.read_object(&entry_key(domain, issuer, position)?, ObjectRead::Whole).await;
    retirement::require_entry(store, domain, issuer, position).await?;
    match read {
        Ok(bytes) => decode_entry(&bytes).map(Some),
        Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
