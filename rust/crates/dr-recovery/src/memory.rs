//! The recovery keys of a storage domain over memory media, for tests.

use std::sync::Arc;

use bijection_object_store::Bucket;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::{
    BucketKeyService, KeyRetirement, Medium, bucket::{MemoryBucket, MemoryKeystore},
    keyrings::{LineageSecrets, PublicationKeyHome},
};
use rtdb_value::error::Result;

use crate::family_head::recovery::witness::authority::{KeyHomeRecoveryKeys, ReplicaRecoveryKeys};

/// The recovery keys of one storage domain as its two regions hold them. Only `serving` reads the serving region.
pub struct RegionalKeyHome {
    pub serving: KeyHomeRecoveryKeys,
    pub recovery: ReplicaRecoveryKeys,
    pub retirement: Arc<KeyRetirement>,
    pub lineages: Arc<LineageSecrets>,
}

pub async fn regional_key_home(domain: &str, serving: &str, recovery: &str) -> Result<RegionalKeyHome> {
    let effects = rtdb_effects::system::effects();
    let storage = StorageDomain::new(domain)?;
    let refused = |error| rtdb_keys::keyrings::custody_error(domain, error);
    let (serving_key, recovery_key) = MemoryKeystore::pair("memory/domain", serving, recovery, effects.entropy().clone())?;
    let medium = |region: &str, key: MemoryKeystore| Medium { bucket: Arc::new(MemoryBucket::new(region)), keystore: Arc::new(key) };
    let (primary, replica) = (medium(serving, serving_key), medium(recovery, recovery_key));
    let (generations, retirement) =
        BucketKeyService::open(storage.clone(), primary, replica.clone(), &effects).await?.with_retirement();
    let master = rtdb_keys::random_key(effects.entropy().as_ref())?;
    let kms = rtdb_keys::memory::memory_kms(&master, effects.entropy().clone());
    let lineage_replica: Arc<dyn Bucket> = rtdb_keys::memory::memory_bucket(recovery);
    let home = PublicationKeyHome::open(
        domain, rtdb_keys::memory::memory_bucket(serving), lineage_replica.clone(), rtdb_keys::keyrings::key_runtime(&effects),
    ).await.map_err(refused)?;
    let lineages = Arc::new(LineageSecrets::new(Arc::new(home), kms.clone()));
    Ok(RegionalKeyHome {
        serving: KeyHomeRecoveryKeys::new(serving.to_owned(), generations, lineages.clone())?,
        recovery: ReplicaRecoveryKeys::open(recovery.to_owned(), storage, replica, lineage_replica, kms, &effects)?,
        retirement: Arc::new(retirement),
        lineages,
    })
}
