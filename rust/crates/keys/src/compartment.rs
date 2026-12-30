//! The names that a pure single-compartment cold object seals under.
//!
//! Each such object has its own [`KeyringId`], derived from its lineage, its one unit and its immutable name. So the
//! retirement of that one keyring destroys the object, and no sibling with the same unit.

#[path = "compartment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compartment_step;
use compartment_step as step;

use rtdb_storage_encoding::key_id::KeyId;
use sha2::{Digest as _, Sha256};

use crate::names::{KeyringId, LineageId};

const COMPARTMENT_KEYRING_DOMAIN: &[u8; 33] = b"rtdb/keys/compartment-keyring/v1\0";

/// Deterministically derives the dedicated [`KeyringId`] for `compartment_unit` inside `lineage`.
pub fn compartment_keyring_id(lineage: LineageId, compartment_unit: KeyId) -> KeyringId {
    let mut hasher = Sha256::new();
    hasher.update(step::key_input(COMPARTMENT_KEYRING_DOMAIN, &lineage.0, &compartment_unit.0));
    let digest: [u8; 32] = hasher.finalize().into();
    KeyringId { lineage, keyring: step::keyring(&digest) }
}

/// Separate each immutable run, including simultaneous jobs and sibling forks.
/// An erasure digest alone grants no authority over another publication.
pub fn cold_object_scope(unit: KeyId, key: &str) -> KeyId {
    let mut hash = Sha256::new();
    hash.update(step::object_prefix(b"rtdb/cold-object/v1\0", &unit.0));
    hash.update(key.as_bytes());
    KeyId(hash.finalize().into())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use {bijection_effects::Key32, bijection_object_store::{Bucket, RegisterError, Condition, BucketEntries, Objects, BucketListPage, Tag, Versioning}, keyhome::{MemoryKeyBucket, MemoryKms}};
    use rtdb_unit_contract::key::ObjectKey;

    use super::*;
    use crate::{
        keyrings::{KeyringRegions, LineageSecrets, PublicationKeyHome, PublicationKeys, UnitKeyrings},
        memory::ManualLeaseClock,
    };

    struct RecoveryRefusingBucket {
        inner: MemoryKeyBucket,
        refusing: AtomicBool,
    }

    impl Objects for RecoveryRefusingBucket {
        fn get<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(path)
        }

        fn put_if<'a>(
            &'a self,
            path: &'a str,
            bytes: Bytes,
            condition: Condition,
        ) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            if path.contains("/keyrings/") && self.refusing.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Busy) });
            }
            self.inner.put_if(path, bytes, condition)
        }
    }

    impl Bucket for RecoveryRefusingBucket {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
            self.inner.versioning()
        }

        fn list<'a>(
            &'a self,
            prefix: &'a str,
        ) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> {
            self.inner.list(prefix)
        }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.inner.list_page(prefix, after, limit)
        }
    }

    #[test]
    fn compartment_key_derivation_is_deterministic_and_isolated_by_lineage_and_unit() {
        let lineage_a = LineageId([1; 16]);
        let lineage_b = LineageId([2; 16]);
        let unit_a = KeyId::of(b"tenant-a");
        let unit_b = KeyId::of(b"tenant-b");

        assert_eq!(
            compartment_keyring_id(lineage_a, unit_a),
            compartment_keyring_id(lineage_a, unit_a),
        );
        assert_ne!(
            compartment_keyring_id(lineage_a, unit_a),
            compartment_keyring_id(lineage_a, unit_b),
        );
        assert_ne!(
            compartment_keyring_id(lineage_a, unit_a),
            compartment_keyring_id(lineage_b, unit_a),
        );
    }

    #[tokio::test]
    async fn publications_under_one_scope_share_its_keyring_and_never_an_ordinal() {
        let clock = Arc::new(ManualLeaseClock::default());
        let serving = Arc::new(MemoryKeyBucket::new("serving"));
        let recovery = Arc::new(RecoveryRefusingBucket {
            inner: MemoryKeyBucket::new("recovery"),
            refusing: AtomicBool::new(false),
        });
        let home = Arc::new(
            PublicationKeyHome::open("compartment-domain", serving.clone(), recovery.clone(), keyhome::KeyRuntime::host())
                .await
                .unwrap(),
        );
        let kms = Arc::new(MemoryKms::new(Key32::new([13; 32]), rtdb_effects::system::entropy()));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, clock));

        let lineage = LineageId([42; 16]);
        let publication = |scope| PublicationKeys::for_compartment(Arc::clone(&keyrings), lineage, scope);
        let object = |name: &str| ObjectKey::new(name).unwrap();
        let unit = KeyId::of(b"tenant-a");
        let (scope, sibling) = (cold_object_scope(unit, "first"), cold_object_scope(unit, "sibling"));
        let ring = compartment_keyring_id(lineage, scope);
        assert_ne!(ring, compartment_keyring_id(lineage, sibling));

        let first = publication(scope);
        let sealed = first.assign(&object("tables/1/data/l02-r20240101-b01.parquet")).await.unwrap().seal;
        first.publish().await.unwrap();
        assert_eq!((sealed.ring(), sealed.object), (ring, 0));

        // This publication seals and stops before `publish`, and the next one runs beside it.
        let stopped = publication(scope);
        let unpublished = stopped.assign(&object("tables/1/data/l02-r20240102-b02.parquet")).await.unwrap().seal;
        let beside = publication(scope).assign(&object("tables/1/data/l02-r20240103-b03.parquet")).await.unwrap().seal;
        assert_eq!((unpublished.ring(), unpublished.object), (ring, 1));
        assert_eq!((beside.ring(), beside.object), (ring, 2));

        let other = publication(sibling);
        other.assign(&object("tables/1/data/l02-r20240104-b04.parquet")).await.unwrap();
        other.publish().await.unwrap();

        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(keyrings.retire(ring).await.is_err());
        assert_eq!(keyrings.settle(ring).await.unwrap(), KeyringRegions::Behind);
        recovery.refusing.store(false, Ordering::SeqCst);
        assert_eq!(keyrings.settle(ring).await.unwrap(), KeyringRegions::Retired);
        assert!(publication(scope).assign(&object("tables/1/data/l02-r20240105-b05.parquet")).await.is_err());
        assert_eq!(keyrings.settle(compartment_keyring_id(lineage, sibling)).await.unwrap(), KeyringRegions::Live);
    }
}
