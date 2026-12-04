//! The exact seals of adapter submits that asked for one, kept beside their receipts (SEALREC-v1): a resend under the
//! same retry key answers the kept seal, whatever happened to the segment since. Archived cuts share the database's
//! prefix. Each receipt seal is filed under the hour its
//! receipt was stamped, so the writer drops a whole hour once every receipt in it has expired, and disposal sweeps the
//! database's prefix.

use rtdb_store::ObjectRead;
use bytes::Bytes;
use rtdb_types::store::ObjectKey;
use crate::storage::ObjectStore;
use rtdb_types::{Result, Timestamp};
use uuid::Uuid;

const HOUR_MICROS: i64 = 3_600_000_000;

/// Everything `database` keeps here, which its disposal sweeps.
pub fn prefix(domain: &str, database: Uuid) -> String {
    format!("data/{domain}/adapter-seals/{}", database.simple())
}

/// Whether the database keeps this object's evidence independently of its current root.
pub fn owns(domain: &str, database: Uuid, key: &ObjectKey) -> bool {
    key.as_str().strip_prefix(&prefix(domain, database)).is_some_and(|tail| tail.starts_with('/'))
}

fn cut_key(domain: &str, database: Uuid, position: u64) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/cuts/{position:016x}", prefix(domain, database)))?)
}

/// The evidence kept for a committed frame before its segment is dropped.
pub async fn cut(store: &dyn ObjectStore, domain: &str, database: Uuid, position: u64) -> Result<Option<Bytes>> {
    read(store, &cut_key(domain, database, position)?).await
}

/// Keeps a committed frame's evidence at its position, create-only.
pub async fn record_cut(sealing: &dyn ObjectStore, domain: &str, database: Uuid, position: u64, evidence: Bytes) -> Result<()> {
    keep(sealing, cut_key(domain, database, position)?, evidence).await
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

fn hour(time: Timestamp) -> u64 {
    u64::try_from(time.0.div_euclid(HOUR_MICROS)).unwrap_or(0)
}

/// Where `database` keeps the seal of the receipt stamped `time` under the principal-scoped receipt key `key`.
fn seal_key(domain: &str, database: Uuid, time: Timestamp, key: &[u8]) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{}/{:016x}/{}", prefix(domain, database), hour(time), crate::storage::upload_tags::hex(&rtdb_store::sha256(key))))?)
}

/// Keeps `seal` through `sealing`, create-only: a racing attempt's record stands.
pub async fn record_seal(sealing: &dyn ObjectStore, domain: &str, database: Uuid, time: Timestamp, key: &[u8], seal: Bytes) -> Result<()> {
    keep(sealing, seal_key(domain, database, time, key)?, seal).await
}

async fn keep(sealing: &dyn ObjectStore, key: ObjectKey, bytes: Bytes) -> Result<()> {
    let name = crate::UnitName::new(key)?;
    match sealing.put_unit(&name, rtdb_columnar::page_layout::ObjectForm::Opaque, bytes).await {
        Ok(_) | Err(rtdb_types::store::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The seal [`record_seal`] kept for the receipt stamped `time` under `key`.
pub async fn seal(store: &dyn ObjectStore, domain: &str, database: Uuid, time: Timestamp, key: &[u8]) -> Result<Option<Bytes>> {
    read(store, &seal_key(domain, database, time, key)?).await
}

async fn read(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    match store.read_object(key, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_types::store::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The most hours a sweep lists one by one; a writer further behind lists every hour once instead.
pub const CATCH_UP_HOURS: u64 = 24 * 7;

/// The newest hour that ends at or before `expired_before`, the time below which every receipt has expired.
pub fn last_expired_hour(expired_before: Timestamp) -> Option<u64> {
    u64::try_from(expired_before.0.div_euclid(HOUR_MICROS)).ok()?.checked_sub(1)
}

/// Every hour `database` keeps seals under, oldest first, from one listing of its prefix.
pub async fn hours(store: &dyn ObjectStore, domain: &str, database: Uuid) -> Result<Vec<u64>> {
    let prefix = prefix(domain, database);
    let mut hours: Vec<u64> = store.list(Some(&ObjectKey::new(prefix.clone())?)).await?.iter()
        .filter_map(|object| object.key.as_str().strip_prefix(&prefix)?.trim_start_matches('/').split('/').next()
            .and_then(|hour| u64::from_str_radix(hour, 16).ok()))
        .collect();
    hours.dedup();
    Ok(hours)
}

/// Deletes every kept seal of `hour`, listing that hour alone. Returns how many it deleted.
pub async fn sweep_hour(store: &dyn ObjectStore, domain: &str, database: Uuid, hour: u64) -> Result<usize> {
    let mut deleted = 0;
    for object in store.list(Some(&ObjectKey::new(format!("{}/{hour:016x}", prefix(domain, database)))?)).await? {
        crate::storage::versioned::delete_missing_ok(store, &object.key).await?;
        deleted += 1;
    }
    Ok(deleted)
}
