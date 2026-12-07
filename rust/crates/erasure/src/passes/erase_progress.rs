//! What the erase job and an adapter's erase record of their own progress beside a database's erase ledger
//! (`erase_ledger`): each database an erase covered and through which root, each object its audit read clean, the
//! landings of punctures no witness judged yet, and an adapter erase request's selector, selection, attempt, frame and
//! seal.
//! The ledger's writer reads none of them.

use rtdb_store::ObjectRead;

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use rtdb_fold_persisted::ledger::erase_ledger;

/// Every prefix `issuer`'s ledger and the progress recorded beside it live under in `domain`, which its disposal sweeps
/// once no descendant reads it.
pub(crate) fn prefixes(domain: &str, issuer: Uuid) -> Vec<String> {
    let mut prefixes = Vec::from(erase_ledger::prefixes(domain, issuer));
    prefixes.extend([crate::progress::EraseProgressRecords::issuer_prefix(domain, issuer), selectors(domain, issuer),
        selections(domain, issuer), frames(domain, issuer), seals(domain, issuer), attempts(domain, issuer),
        settled_prefix(domain, issuer)]);
    prefixes
}

fn selectors(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/selectors/{}", issuer.simple())
}

/// Where `issuer` records the selector digest of the erase request under the transaction key `key`: one object per
/// key, named by the key's digest so that no name holds the key, and holding the selector's digest.
fn selector_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", selectors(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

/// The selector digest [`claim_selector`] recorded for `key`, or `None` while unclaimed.
pub(crate) async fn selector(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<[u8; 32]>> {
    match store.read_object(&selector_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => <[u8; 32]>::try_from(bytes.as_ref()).map(Some)
            .map_err(|_| Anomaly::fault("rtdb/erase-selector", "An erase selector digest is not 32 bytes")),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Claims `key` for the erase request whose selector digest is `digest`, create-only: of two requests racing under
/// one key, the second finds the first's record and refuses `rtdb/idempotency-key` unless it names the same rows.
pub(crate) async fn claim_selector(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], digest: [u8; 32]) -> Result<()> {
    let object = selector_key(domain, issuer, key)?;
    match erase_ledger::put_unit(store, object.clone(), Bytes::copy_from_slice(&digest)).await {
        Ok(()) => Ok(()),
        Err(rtdb_blob::error::Error::ConflictingObject(_)) if store.read_object(&object, ObjectRead::Whole).await?.as_ref() == digest => Ok(()),
        Err(rtdb_blob::error::Error::ConflictingObject(_)) => Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Conflict,
            "rtdb/idempotency-key", "The key belongs to an erase of other rows")),
        Err(error) => Err(error.into()),
    }
}

/// Where `issuer` records what the erase request under `key` resolved to, beside its selector claim.
pub(crate) fn selection_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", selections(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

fn selections(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/selections/{}", issuer.simple())
}

/// Records `selection` for the erase request under `key` through `sealing`, create-only: a racing attempt's record
/// stands.
pub(crate) async fn record_selection(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], selection: Bytes) -> Result<()> {
    match erase_ledger::put_unit(sealing, selection_key(domain, issuer, key)?, selection).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// What the erase request under `key` resolved to, or `None` while nothing is recorded.
pub(crate) async fn selection(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.read_object(&selection_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn attempts(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/attempts/{}", issuer.simple())
}

fn attempt_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", attempts(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

/// Records, through `sealing` and before the erase request under `key` transacts, the head position `from` it commits
/// above, create-only: the first attempt's record stands, so a retry looks for a commit from the earliest attempt on.
pub(crate) async fn record_attempt(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], from: u64) -> Result<()> {
    match erase_ledger::put_unit(sealing, attempt_key(domain, issuer, key)?, Bytes::copy_from_slice(&from.to_be_bytes())).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The head position the first attempt of the erase request under `key` recorded, or `None` where none transacted.
pub(crate) async fn attempt(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<u64>> {
    match store.read_object(&attempt_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => <[u8; 8]>::try_from(bytes.as_ref()).map(|from| Some(u64::from_be_bytes(from)))
            .map_err(|_| Anomaly::fault("rtdb/erase-attempt", "An erase attempt's recorded position is not 8 bytes")),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn frames(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/frames/{}", issuer.simple())
}

/// Where `issuer` records the frame digest of the cut the erase request under `key` answered, beside its selection.
fn frame_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", frames(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

/// Records `frame`, the digest of the frame at the cut the erase request under `key` answered (empty at position zero),
/// through `sealing`, create-only: a racing attempt's record stands.
pub(crate) async fn record_frame(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], frame: Bytes) -> Result<()> {
    match erase_ledger::put_unit(sealing, frame_key(domain, issuer, key)?, frame).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The frame digest [`record_frame`] recorded for the erase request under `key`, or `None` while it has not answered.
pub(crate) async fn frame(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.read_object(&frame_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn seals(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/seals/{}", issuer.simple())
}

fn seal_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", seals(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

/// Records `seal`, the writer's exact seal of the batch ending at the cut the erase request under `key` answered, with
/// its segment genesis, through `sealing`, create-only: a racing attempt's record stands, and every retry answers it.
pub(crate) async fn record_seal(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], seal: Bytes) -> Result<()> {
    match erase_ledger::put_unit(sealing, seal_key(domain, issuer, key)?, seal).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The seal [`record_seal`] recorded for the erase request under `key`, or `None` while it has not answered.
pub(crate) async fn seal(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.read_object(&seal_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn settled_prefix(domain: &str, issuer: Uuid) -> String {
    format!("data/{domain}/erase-ledger/settled/{}", issuer.simple())
}

fn settled_key(domain: &str, issuer: Uuid, key: &[u8]) -> Result<ObjectKey> {
    use sha2::{Digest as _, Sha256};
    Ok(ObjectKey::new(format!("{}/{}", settled_prefix(domain, issuer), rtdb_unit_store::upload_tags::hex(&Sha256::digest(key))))?)
}

/// Records the settled adapter erase reply for `key`, create-only: a racing attempt's record stands.
pub(crate) async fn record_settled(sealing: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8], settled: Bytes) -> Result<()> {
    match erase_ledger::put_unit(sealing, settled_key(domain, issuer, key)?, settled).await {
        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The settled adapter erase reply recorded for `key`, or `None` while unsettled.
pub(crate) async fn settled(store: &dyn ObjectStore, domain: &str, issuer: Uuid, key: &[u8]) -> Result<Option<Bytes>> {
    match store.read_object(&settled_key(domain, issuer, key)?, ObjectRead::Whole).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;

    #[tokio::test]
    async fn of_two_requests_racing_under_one_key_only_the_first_selector_claims_it() {
        let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let issuer = Uuid::from_u128(7);
        let (first, second) = tokio::join!(
            claim_selector(store.as_ref(), "domain", issuer, b"key", [1; 32]),
            claim_selector(store.as_ref(), "domain", issuer, b"key", [2; 32]),
        );
        let refused = match (first, second) {
            (Ok(()), Err(refused)) | (Err(refused), Ok(())) => refused,
            outcomes => panic!("exactly one racing request claims the key, got {outcomes:?}"),
        };
        assert_eq!((refused.category, refused.code.as_str()), (rtdb_value::error::AnomalyCategory::Conflict, "rtdb/idempotency-key"));

        let winner = store.read_object(&selector_key("domain", issuer, b"key").unwrap(), ObjectRead::Whole).await.unwrap();
        claim_selector(store.as_ref(), "domain", issuer, b"key", winner.as_ref().try_into().unwrap()).await
            .expect("a retry of the claiming request names the same rows");
        claim_selector(store.as_ref(), "domain", issuer, b"other key", [2; 32]).await.expect("another key is unclaimed");
    }
}
