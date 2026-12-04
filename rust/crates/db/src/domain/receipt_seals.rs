//! The exact seals of adapter submits that asked for one, kept beside their receipts (SEALREC-v1): a resend under the
//! same retry key answers the kept seal, whatever happened to the segment since. Each is filed under the hour its
//! receipt was stamped, so the writer drops a whole hour once every receipt in it has expired, and disposal sweeps the
//! database's prefix.

use bytes::Bytes;
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Result, Timestamp};
use uuid::Uuid;

const HOUR_MICROS: i64 = 3_600_000_000;

/// Everything `database` keeps here, which its disposal sweeps.
pub(crate) fn prefix(domain: &str, database: Uuid) -> String {
    format!("data/{domain}/adapter-seals/{}", database.simple())
}

fn hour(time: Timestamp) -> u64 {
    u64::try_from(time.0.div_euclid(HOUR_MICROS)).unwrap_or(0)
}

/// Where `database` keeps the seal of the receipt stamped `time` under the principal-scoped receipt key `key`.
fn seal_key(domain: &str, database: Uuid, time: Timestamp, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{:016x}/{}", prefix(domain, database), hour(time), super::tags::hex(&Sha256::digest(key))))?)
}

/// Keeps `seal` through `sealing`, create-only: a racing attempt's record stands.
pub(crate) async fn record_seal(sealing: &dyn ObjectStore, domain: &str, database: Uuid, time: Timestamp, key: &[u8], seal: Bytes) -> Result<()> {
    match super::erase_ledger::put_unit(sealing, seal_key(domain, database, time, key)?, seal).await {
        Ok(()) | Err(rtdb_storage::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The seal [`record_seal`] kept for the receipt stamped `time` under `key`.
pub(crate) async fn seal(store: &dyn ObjectStore, domain: &str, database: Uuid, time: Timestamp, key: &[u8]) -> Result<Option<Bytes>> {
    match store.get(&seal_key(domain, database, time, key)?).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Deletes every kept seal of an hour that ends at or before `expired_before`, the time below which every receipt has
/// expired. Returns how many it deleted.
pub(crate) async fn sweep_expired(store: &dyn ObjectStore, domain: &str, database: Uuid, expired_before: Timestamp) -> Result<usize> {
    let prefix = prefix(domain, database);
    let mut deleted = 0;
    for object in store.list(Some(&ObjectKey::new(prefix.clone())?)).await? {
        let Some(hour) = object.key.as_str().strip_prefix(&prefix).and_then(|rest| rest.trim_start_matches('/').split('/').next())
            .and_then(|hour| u64::from_str_radix(hour, 16).ok())
        else { continue };
        let ends = i64::try_from(hour.saturating_add(1)).unwrap_or(i64::MAX).saturating_mul(HOUR_MICROS);
        if ends <= expired_before.0 {
            super::versioned::delete_missing_ok(store, &object.key).await?;
            deleted += 1;
        }
    }
    Ok(deleted)
}
