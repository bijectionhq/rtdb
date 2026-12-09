//! The key home's copy of a keyring in each region (round 28 G4).
//!
//! The key home keeps every key object in two unversioned buckets: the primary in the serving region and the
//! secondary in the cell's recovery region. A keyring puncture is written to the primary first and then followed into
//! the secondary; one whose follow failed is not acknowledged, but the primary already holds it. A retried keyring
//! update over a primary that already holds the puncture changes nothing, so it writes nothing and follows nothing:
//! the recovery region's copy can stay at the revision from before the puncture, with the erased pages' keys still
//! derivable from it.
//!
//! An erase is purged only when every copy in every region is gone, so the erase job does not take the serving
//! region's answer for the recovery region's. [`KeyringCopies::follow`] reads both copies of a keyring and brings the
//! recovery copy to the serving copy's bytes, which carry the serving copy's revision.
//!
//! - It reads the recovery copy first. The serving region takes every write before the recovery region does, so the
//!   serving copy read after it is at least as new, and copying it never rolls the recovery copy back.
//! - It writes only over the recovery copy it read (`If-Match`, or create-only where it read none), so a follow that
//!   keyhome makes meanwhile wins and this one is answered [`RecoveryCopy::Behind`], to be read again.
//! - It copies the serving copy's bytes as they are, the same bytes keyhome's own follow writes, so it reads no key
//!   material and no revision, and changes no format.
//!
//! Nothing here writes the serving region's copy, and nothing here reads a key.

use std::sync::Arc;

use keyhome::{Error as HomeError, KeyBucket, Precondition};
use rtdb_blob::error::{Error, Result};
use rtdb_budget::kernel::KeyringId;

/// Where the recovery region's copy of a keyring stands against the serving region's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryCopy {
    /// The recovery region holds exactly what the serving region holds, punctures included; or neither holds the
    /// keyring.
    InStep,
    /// The recovery region holds less than the serving region, changed while this read it, or could not be reached: it
    /// may still hold a key the serving region punctured.
    Behind,
}

/// Passive: the two regional copies of the domain's keyrings, over the key home's two buckets.
#[derive(Clone)]
pub struct KeyringCopies {
    domain: String,
    serving: Arc<dyn KeyBucket>,
    recovery: Arc<dyn KeyBucket>,
}

impl KeyringCopies {
    /// The keyrings of the key home of `domain`, whose primary bucket `serving` is in the serving region and whose
    /// secondary bucket `recovery` is in the recovery region: the two the domain's key home opens over.
    pub fn new(domain: impl Into<String>, serving: Arc<dyn KeyBucket>, recovery: Arc<dyn KeyBucket>) -> Self {
        Self { domain: domain.into(), serving, recovery }
    }

    /// The key home's object name of `ring`, as keyhome lays keyrings out: `keys/<domain>/keyrings/<lineage>/<keyring>`,
    /// each id in lowercase hex. The cell's IAM grants name the same layout (`keyrings/*`).
    fn path(&self, ring: KeyringId) -> String {
        format!("keys/{}/keyrings/{}/{}", self.domain, hex(&ring.lineage.0), hex(&ring.keyring))
    }

    /// Brings the recovery region's copy of `ring` to the serving region's, and answers where it stands.
    pub async fn follow(&self, ring: KeyringId) -> Result<RecoveryCopy> {
        let path = self.path(ring);
        let held = match self.recovery.get(&path).await {
            Ok(held) => held,
            // A recovery region out of reach holds what it held: the erase waits for it, overdue past its deadline.
            Err(HomeError::Unavailable(_)) => return Ok(RecoveryCopy::Behind),
            Err(error) => return Err(copy_error(&path, error)),
        };
        let serving = self.serving.get(&path).await.map_err(|error| copy_error(&path, error))?;
        let (bytes, condition) = match (serving, held) {
            (None, None) => return Ok(RecoveryCopy::InStep),
            (Some((serving, _)), Some((held, _))) if serving == held => return Ok(RecoveryCopy::InStep),
            // The serving region takes every write first: a recovery copy with no serving copy is drift, never caught
            // up from here.
            (None, Some(_)) => return Ok(RecoveryCopy::Behind),
            (Some((serving, _)), None) => (serving, Precondition::Absent),
            (Some((serving, _)), Some((_, tag))) => (serving, Precondition::Matches(tag)),
        };
        match self.recovery.put(&path, bytes, Some(condition)).await {
            Ok(_) => Ok(RecoveryCopy::InStep),
            Err(HomeError::Conflict | HomeError::Unavailable(_)) => Ok(RecoveryCopy::Behind),
            Err(error) => Err(copy_error(&path, error)),
        }
    }
}

fn copy_error(path: &str, error: HomeError) -> Error {
    Error::Remote { key: path.to_owned(), message: format!("The key home's regional copy is unreadable: {error}") }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use keyhome::MemoryKeyBucket;
    use rtdb_budget::kernel::LineageId;

    use super::*;

    const RING: KeyringId = KeyringId { lineage: LineageId([1; 16]), keyring: [2; 16] };

    fn copies() -> (Arc<MemoryKeyBucket>, Arc<MemoryKeyBucket>, KeyringCopies) {
        let (serving, recovery) = (Arc::new(MemoryKeyBucket::new("serving")), Arc::new(MemoryKeyBucket::new("recovery")));
        let copies = KeyringCopies::new("d", serving.clone(), recovery.clone());
        (serving, recovery, copies)
    }

    const PATH: &str = "keys/d/keyrings/01010101010101010101010101010101/02020202020202020202020202020202";

    #[tokio::test]
    async fn a_recovery_copy_holding_the_serving_bytes_is_in_step_and_is_not_rewritten() {
        let (serving, recovery, copies) = copies();
        serving.put(PATH, Bytes::from_static(b"punctured"), None).await.unwrap();
        let tag = recovery.put(PATH, Bytes::from_static(b"punctured"), None).await.unwrap();
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::InStep);
        assert_eq!(recovery.get(PATH).await.unwrap().unwrap().1, tag, "an in-step copy is left as it is");
    }

    #[tokio::test]
    async fn a_recovery_copy_from_before_the_puncture_is_brought_to_the_serving_copy() {
        let (serving, recovery, copies) = copies();
        recovery.put(PATH, Bytes::from_static(b"before"), None).await.unwrap();
        serving.put(PATH, Bytes::from_static(b"punctured"), None).await.unwrap();
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::InStep);
        assert_eq!(recovery.get(PATH).await.unwrap().unwrap().0, Bytes::from_static(b"punctured"));
    }

    #[tokio::test]
    async fn a_missing_recovery_copy_is_created_from_the_serving_copy() {
        let (serving, recovery, copies) = copies();
        serving.put(PATH, Bytes::from_static(b"punctured"), None).await.unwrap();
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::InStep);
        assert_eq!(recovery.get(PATH).await.unwrap().unwrap().0, Bytes::from_static(b"punctured"));
    }

    #[tokio::test]
    async fn a_recovery_copy_with_no_serving_copy_is_behind_and_untouched() {
        let (_, recovery, copies) = copies();
        recovery.put(PATH, Bytes::from_static(b"stray"), None).await.unwrap();
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::Behind);
        assert_eq!(recovery.get(PATH).await.unwrap().unwrap().0, Bytes::from_static(b"stray"));
    }

    /// A recovery bucket out of reach.
    struct Unreachable;

    impl KeyBucket for Unreachable {
        fn name(&self) -> &str { "unreachable" }
        fn versioning(&self) -> futures::future::BoxFuture<'_, keyhome::Result<keyhome::Versioning>> {
            Box::pin(async { Ok(keyhome::Versioning::Unversioned) })
        }
        fn get<'a>(&'a self, _: &'a str) -> futures::future::BoxFuture<'a, keyhome::Result<Option<(Bytes, keyhome::Tag)>>> {
            Box::pin(async { Err(HomeError::Unavailable("the recovery region is out of reach".into())) })
        }
        fn put<'a>(&'a self, _: &'a str, _: Bytes, _: Option<Precondition>) -> futures::future::BoxFuture<'a, keyhome::Result<keyhome::Tag>> {
            Box::pin(async { Err(HomeError::Unavailable("the recovery region is out of reach".into())) })
        }
    }

    #[tokio::test]
    async fn an_unreachable_recovery_region_is_behind_rather_than_a_failure() {
        let serving = Arc::new(MemoryKeyBucket::new("serving"));
        serving.put(PATH, Bytes::from_static(b"punctured"), None).await.unwrap();
        let copies = KeyringCopies::new("d", serving, Arc::new(Unreachable));
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::Behind);
    }

    #[tokio::test]
    async fn no_copy_in_either_region_is_in_step() {
        let (_, _, copies) = copies();
        assert_eq!(copies.follow(RING).await.unwrap(), RecoveryCopy::InStep);
    }
}
