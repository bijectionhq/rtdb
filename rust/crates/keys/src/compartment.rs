//! Per-compartment cold encryption key derivation and fail-closed two-region retirement custody.
//!
//! Pure single-compartment cold Parquet runs seal under one deterministic [`KeyringId`] per
//! `(LineageId, UnitDigest)` in the domain's two-region [`UnitKeyrings`] key home. Retiring that
//! compartment's keyring writes its tombstone to the serving region and follows it to the recovery
//! region; [`CompartmentKeyScope::is_compartment_key_retired_in_all_regions`] returns `Ok(true)`
//! only when [`UnitKeyrings::settle`] positively observes [`KeyringRegions::Retired`] in both
//! regions (`PunctureReachesEveryRegion`).

use std::{collections::BTreeSet, sync::Arc};

use rtdb_value::{
    coord::SpaceId,
    error::{Anomaly, Result},
    unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};

use crate::{
    GenerationState, KeyService,
    database_keys::DatabaseKeys,
    keyrings::{KeyringRegions, PublicationKeys, UnitKeyrings},
    names::{KeyName, KeyringId, LineageId},
};

const COMPARTMENT_KEYRING_DOMAIN: &[u8] = b"rtdb/keys/compartment-keyring/v1\0";
const COMPARTMENT_SPACE_DOMAIN: &[u8] = b"rtdb/keys/compartment-space/v1\0";

/// Deterministically derives the dedicated [`KeyringId`] for `compartment_unit` inside `lineage`.
pub fn compartment_keyring_id(lineage: LineageId, compartment_unit: UnitDigest) -> KeyringId {
    let mut hasher = Sha256::new();
    hasher.update(COMPARTMENT_KEYRING_DOMAIN);
    hasher.update(lineage.0);
    hasher.update(compartment_unit.0);
    let digest: [u8; 32] = hasher.finalize().into();
    let mut keyring = [0u8; 16];
    keyring.copy_from_slice(&digest[..16]);
    KeyringId { lineage, keyring }
}

/// Separate each immutable run, including simultaneous jobs and sibling forks.
/// An erasure digest alone grants no authority over another publication.
pub fn cold_object_scope(unit: UnitDigest, key: &str) -> UnitDigest {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/cold-object/v1\0");
    hash.update(unit.0);
    hash.update(key.as_bytes());
    UnitDigest(hash.finalize().into())
}

/// Deterministically derives the dedicated [`SpaceId`] for a `KeyService`-backed generation series
/// belonging to `compartment_unit` inside `domain`.
pub fn compartment_key_space(domain: SpaceId, compartment_unit: UnitDigest) -> SpaceId {
    let mut hasher = Sha256::new();
    hasher.update(COMPARTMENT_SPACE_DOMAIN);
    hasher.update(domain.0);
    hasher.update(compartment_unit.0);
    SpaceId(hasher.finalize().into())
}

/// Passive: per-compartment cold encryption keyring custody for one fork family.
#[derive(Clone)]
pub struct CompartmentKeyScope {
    keyrings: Arc<UnitKeyrings>,
    lineage: LineageId,
}

impl CompartmentKeyScope {
    pub fn new(keyrings: Arc<UnitKeyrings>, lineage: LineageId) -> Self {
        Self { keyrings, lineage }
    }

    pub fn lineage(&self) -> LineageId {
        self.lineage
    }

    pub fn keyrings(&self) -> &Arc<UnitKeyrings> {
        &self.keyrings
    }

    /// Deterministic [`KeyringId`] owning every pure single-compartment cold run of `compartment_unit`.
    pub fn keyring_id(&self, compartment_unit: UnitDigest) -> KeyringId {
        compartment_keyring_id(self.lineage, compartment_unit)
    }

    /// Returns the [`PublicationKeys`] handle for sealing pure cold runs of `compartment_unit`.
    ///
    /// Every publication for the same compartment reserves each ordinal in the compartment keyring by compare-and-set
    /// before sealing ([`UnitKeyrings::reserve_ordinal`]), so each cold run gets a fresh GGM object subtree under the
    /// single compartment keyring, even beside a publication that crashed before `publish` or one running concurrently.
    pub fn compartment_unit_keyring(&self, compartment_unit: UnitDigest) -> PublicationKeys {
        PublicationKeys::for_compartment(Arc::clone(&self.keyrings), self.lineage, compartment_unit)
    }

    /// Ensures the compartment's keyring exists in both serving and recovery key-home buckets.
    /// Refuses with a key-punctured anomaly if the compartment was already retired.
    pub async fn ensure_compartment_key(&self, compartment_unit: UnitDigest) -> Result<KeyringId> {
        let ring = self.keyring_id(compartment_unit);
        self.keyrings.ensure_keyring(ring).await.map_err(Anomaly::from)?;
        Ok(ring)
    }

    /// Retires `compartment_unit`'s keyring in both key-home buckets, crypto-shredding every cold
    /// run sealed under it in O(1) without rewriting object-store Parquet files.
    pub async fn retire_compartment_key(&self, compartment_unit: UnitDigest) -> Result<()> {
        let ring = self.keyring_id(compartment_unit);
        self.keyrings.retire(ring).await.map_err(Anomaly::from)
    }

    /// Fail-closed two-region check: returns `Ok(true)` iff both serving and recovery key-home
    /// buckets hold the tombstone for `compartment_unit`'s keyring ([`KeyringRegions::Retired`]).
    ///
    /// Returns `Ok(false)` while the keyring is still `Live`, while the recovery region is
    /// `Behind` / unreachable, or while the keyring is `Absent`.
    pub async fn is_compartment_key_retired_in_all_regions(
        &self,
        compartment_unit: UnitDigest,
    ) -> Result<bool> {
        let ring = self.keyring_id(compartment_unit);
        match self.keyrings.settle(ring).await.map_err(Anomaly::from)? {
            KeyringRegions::Retired => Ok(true),
            KeyringRegions::Live | KeyringRegions::Behind | KeyringRegions::Absent => Ok(false),
        }
    }

    /// Collects the subset of `compartments` whose compartment keyrings are confirmed retired in
    /// every region.
    pub async fn retired_compartments_in_all_regions(
        &self,
        compartments: impl IntoIterator<Item = UnitDigest>,
    ) -> Result<BTreeSet<UnitDigest>> {
        let mut retired = BTreeSet::new();
        for unit in compartments {
            if self.is_compartment_key_retired_in_all_regions(unit).await? {
                retired.insert(unit);
            }
        }
        Ok(retired)
    }
}

/// Fail-closed two-region retirement check for one `KeyService` generation (`BucketKeyService` /
/// `DatabaseKeys`).
///
/// Returns `Ok(true)` only when `service.qualification().replica_in_step` holds and
/// `service.state(name)` positively reports [`GenerationState::Destroyed`] (both primary and
/// replica buckets hold the tombstone). Returns `Ok(false)` for `Live`, `Destroying`, `Absent`,
/// single-region services, or drifted key media.
pub async fn is_generation_retired_in_all_regions(
    service: &dyn KeyService,
    name: KeyName,
) -> Result<bool> {
    if !service.qualification().replica_in_step {
        return Ok(false);
    }
    Ok(service.state(name).await? == GenerationState::Destroyed)
}

/// Fail-closed two-region retirement check for every generation `1..=through_generation` of `keys`.
pub async fn is_database_series_retired_in_all_regions(
    keys: &DatabaseKeys,
    through_generation: u64,
) -> Result<bool> {
    if through_generation == 0 || !keys.service().qualification().replica_in_step {
        return Ok(false);
    }
    for generation in 1..=through_generation {
        if keys.state(generation).await? != GenerationState::Destroyed {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::future::BoxFuture;
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
    use rtdb_blob::key::ObjectKey;
    use uuid::Uuid;

    use super::*;
    use crate::{
        BucketKeyService, BucketPosture, KeyBucket, Medium, StorageDomain,
        bucket::{MemoryBucket, MemoryDomainKey},
        keyrings::{LineageSecrets, PublicationKeyHome},
        memory::{LocalKeyService, ManualLeaseClock},
        service::RetirementBackend,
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
        ) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            self.inner.list(prefix)
        }

        fn delete<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
            self.inner.delete(path)
        }
    }

    struct FailingReplicaKeyBucket {
        inner: MemoryBucket,
        failing: AtomicBool,
    }

    #[async_trait]
    impl KeyBucket for FailingReplicaKeyBucket {
        async fn posture(&self) -> Result<BucketPosture> {
            self.inner.posture().await
        }

        async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
            self.inner.get(name).await
        }

        async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
            self.inner.create(name, bytes).await
        }

        async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
            if self.failing.load(Ordering::SeqCst) {
                return Err(Anomaly::from_code(
                    crate::errors::KEY_MEDIA_DRIFT,
                    "recovery key bucket unavailable",
                ));
            }
            self.inner.replace(name, bytes).await
        }
    }

    #[test]
    fn compartment_key_derivation_is_deterministic_and_isolated_by_lineage_and_unit() {
        let lineage_a = LineageId([1; 16]);
        let lineage_b = LineageId([2; 16]);
        let unit_a = UnitDigest::of(b"tenant-a");
        let unit_b = UnitDigest::of(b"tenant-b");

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

        let domain = SpaceId([9; 32]);
        assert_eq!(
            compartment_key_space(domain, unit_a),
            compartment_key_space(domain, unit_a),
        );
        assert_ne!(
            compartment_key_space(domain, unit_a),
            compartment_key_space(domain, unit_b),
        );
    }

    #[tokio::test]
    async fn compartment_keyring_fails_closed_when_only_one_region_is_retired_and_succeeds_once_both_settle() {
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

        let scope = CompartmentKeyScope::new(Arc::clone(&keyrings), LineageId([42; 16]));
        let tenant_a = UnitDigest::of(b"tenant-a");
        let tenant_b = UnitDigest::of(b"tenant-b");
        let absent = UnitDigest::of(b"tenant-absent");

        let a = super::cold_object_scope(tenant_a, "first");
        let b = super::cold_object_scope(tenant_a, "sibling");
        let first = scope.ensure_compartment_key(a).await.unwrap();
        let sibling = scope.ensure_compartment_key(b).await.unwrap();
        assert_ne!(first, sibling);
        scope.retire_compartment_key(a).await.unwrap();
        assert_eq!(scope.ensure_compartment_key(b).await.unwrap(), sibling);

        // Absent compartment fails closed.
        assert!(!scope.is_compartment_key_retired_in_all_regions(absent).await.unwrap());

        // Two separate cold runs for tenant_a share one compartment keyring with non-colliding ordinals.
        let run1 = ObjectKey::new("tables/1/data/l02-r20240101-b01.parquet").unwrap();
        let run2 = ObjectKey::new("tables/1/data/l02-r20240102-b02.parquet").unwrap();
        let pub1 = scope.compartment_unit_keyring(tenant_a);
        let seal1 = pub1.assign(&run1).await.unwrap().seal;
        pub1.publish().await.unwrap();
        assert_eq!(seal1.ring(), scope.keyring_id(tenant_a));
        assert_eq!(seal1.object, 0);

        let pub2 = scope.compartment_unit_keyring(tenant_a);
        let seal2 = pub2.assign(&run2).await.unwrap().seal;
        pub2.publish().await.unwrap();
        assert_eq!(seal2.ring(), scope.keyring_id(tenant_a));
        assert_eq!(seal2.object, 1);

        // Tenant B lives independently in its own compartment keyring.
        scope.ensure_compartment_key(tenant_b).await.unwrap();
        assert!(!scope.is_compartment_key_retired_in_all_regions(tenant_a).await.unwrap());
        assert!(!scope.is_compartment_key_retired_in_all_regions(tenant_b).await.unwrap());

        // Take recovery region offline: retirement tombstones serving only and MUST fail closed (false).
        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(scope.retire_compartment_key(tenant_a).await.is_err());
        assert!(!scope.is_compartment_key_retired_in_all_regions(tenant_a).await.unwrap());
        assert!(
            scope
                .retired_compartments_in_all_regions([tenant_a, tenant_b, absent])
                .await
                .unwrap()
                .is_empty()
        );

        // Bring recovery region back: settle follows the tombstone into recovery and confirms both regions retired.
        recovery.refusing.store(false, Ordering::SeqCst);
        assert!(scope.is_compartment_key_retired_in_all_regions(tenant_a).await.unwrap());
        assert!(!scope.is_compartment_key_retired_in_all_regions(tenant_b).await.unwrap());
        assert_eq!(
            scope
                .retired_compartments_in_all_regions([tenant_a, tenant_b, absent])
                .await
                .unwrap(),
            BTreeSet::from([tenant_a]),
        );

        // A publication that sealed a run and died before `publish`, and one running beside it, never share an ordinal.
        let crashed = scope.compartment_unit_keyring(tenant_b);
        let unpublished = crashed.assign(&ObjectKey::new("tables/2/data/l02-r20240104-b04.parquet").unwrap()).await.unwrap().seal;
        let beside = scope.compartment_unit_keyring(tenant_b);
        let next = beside.assign(&ObjectKey::new("tables/2/data/l02-r20240105-b05.parquet").unwrap()).await.unwrap().seal;
        assert_eq!(unpublished.ring(), next.ring());
        assert_ne!(unpublished.object, next.object, "a shared keyring's ordinals have one owner: the keyring");

        // Tombstone permanently blocks re-creation or new sealing under the retired compartment.
        assert!(scope.ensure_compartment_key(tenant_a).await.is_err());
        let run3 = ObjectKey::new("tables/1/data/l02-r20240103-b03.parquet").unwrap();
        assert!(scope.compartment_unit_keyring(tenant_a).assign(&run3).await.is_err());
    }

    #[tokio::test]
    async fn generation_retirement_check_requires_both_regions_destroyed_and_replica_in_step() {
        let (primary_key, replica_key) =
            MemoryDomainKey::pair("k-comp", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let replica_bucket = Arc::new(FailingReplicaKeyBucket {
            inner: MemoryBucket::new("eu-west-1"),
            failing: AtomicBool::new(false),
        });
        let service = Arc::new(
            BucketKeyService::open(
                StorageDomain::new("cold-compartments").unwrap(),
                Medium {
                    bucket: Arc::new(MemoryBucket::new("eu-north-1")),
                    key: Arc::new(primary_key),
                },
                Medium {
                    bucket: replica_bucket.clone(),
                    key: Arc::new(replica_key),
                },
                &rtdb_effects::system::effects(),
            )
            .await
            .unwrap(),
        );
        let space = compartment_key_space(SpaceId([7; 32]), UnitDigest::of(b"tenant-gen"));
        let db_keys = DatabaseKeys::new(
            Arc::clone(&service) as Arc<dyn KeyService>,
            Uuid::from_bytes([7; 16]),
            space,
        );
        db_keys.create(1).await.unwrap();
        assert!(!is_generation_retired_in_all_regions(service.as_ref(), db_keys.name(1)).await.unwrap());
        assert!(!is_database_series_retired_in_all_regions(&db_keys, 1).await.unwrap());

        // Primary tombstoned while replica fails -> Destroying -> fail-closed false.
        replica_bucket.failing.store(true, Ordering::SeqCst);
        assert!(service.destroy_key(db_keys.name(1)).await.is_err());
        assert_eq!(db_keys.state(1).await.unwrap(), GenerationState::Destroying);
        assert!(!is_generation_retired_in_all_regions(service.as_ref(), db_keys.name(1)).await.unwrap());
        assert!(!is_database_series_retired_in_all_regions(&db_keys, 1).await.unwrap());

        // Replica recovers and accepts tombstone -> Destroyed -> true.
        replica_bucket.failing.store(false, Ordering::SeqCst);
        service.destroy_key(db_keys.name(1)).await.unwrap();
        assert_eq!(db_keys.state(1).await.unwrap(), GenerationState::Destroyed);
        assert!(is_generation_retired_in_all_regions(service.as_ref(), db_keys.name(1)).await.unwrap());
        assert!(is_database_series_retired_in_all_regions(&db_keys, 1).await.unwrap());

        // Single-region LocalKeyService (replica_in_step == false) always fails closed.
        let (local, retirement) = LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
        let local_name = KeyName { space, generation: 1 };
        local.create(local_name).await.unwrap();
        retirement.destroy_generation(local_name).await.unwrap();
        assert!(!is_generation_retired_in_all_regions(local.as_ref(), local_name).await.unwrap());
    }
}
