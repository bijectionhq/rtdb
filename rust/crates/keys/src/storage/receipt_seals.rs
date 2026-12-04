//! The kept evidence for adapter cuts and restore retries under one disposal prefix.

use rtdb_store::ObjectRead;
use bytes::Bytes;
use rtdb_types::store::ObjectKey;
use crate::storage::ObjectStore;
use rtdb_types::Result;
use uuid::Uuid;

/// Everything `database` keeps here, which its disposal sweeps.
pub fn prefix(domain: &str, database: Uuid) -> String {
    format!("data/{domain}/adapter-seals/{}", database.simple())
}

/// Whether the database keeps this object's evidence independently of its current root.
pub fn owns(domain: &str, database: Uuid, key: &ObjectKey) -> bool {
    key.as_str().strip_prefix(&prefix(domain, database)).is_some_and(|tail| tail.starts_with('/'))
}

fn restore_key(domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/restores/{}", prefix(domain, database), crate::storage::upload_tags::hex(retry)))?)
}

pub async fn restore(store: &dyn ObjectStore, domain: &str, database: Uuid, retry: &[u8; 32]) -> Result<Option<Bytes>> {
    read(store, &restore_key(domain, database, retry)?).await
}

pub async fn record_restore(store: &dyn ObjectStore, domain: &str, database: Uuid, retry: &[u8; 32], receipt: Bytes) -> Result<()> {
    keep(store, restore_key(domain, database, retry)?, receipt).await
}

pub(super) async fn keep(sealing: &dyn ObjectStore, key: ObjectKey, bytes: Bytes) -> Result<()> {
    let name = crate::UnitName::new(key)?;
    match sealing.put_unit(&name, rtdb_columnar::page_layout::ObjectForm::Opaque, bytes).await {
        Ok(_) | Err(rtdb_types::store::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn read(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    match store.read_object(key, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_types::store::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}
