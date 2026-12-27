//! The recovery keys of a storage domain over memory media, for tests.

use std::sync::Arc;

use {logkeeper_primitives::Key32, bijection_object_store::Bucket, keyhome::{MemoryKeyBucket, MemoryKms}};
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
    let refused = |error: keyhome::Error| rtdb_value::error::Anomaly::from_code(rtdb_keys::errors::KEY_HOME, error.to_string());
    let (serving_key, recovery_key) = MemoryKeystore::pair("memory/domain", serving, recovery, effects.entropy().clone())?;
    let medium = |region: &str, key: MemoryKeystore| Medium { bucket: Arc::new(MemoryBucket::new(region)), keystore: Arc::new(key) };
    let (primary, replica) = (medium(serving, serving_key), medium(recovery, recovery_key));
    let (generations, retirement) =
        BucketKeyService::open(storage.clone(), primary, replica.clone(), &effects).await?.with_retirement();
    let kms: Arc<dyn keyhome::Kms> = Arc::new(MemoryKms::new(
        effects.entropy().as_ref().draw_key().map_err(|_| refused(keyhome::Error::Unavailable("key entropy unavailable".into())))?, effects.entropy().clone(),
    ));
    let lineage_replica: Arc<dyn Bucket> = Arc::new(MemoryKeyBucket::new(recovery));
    let home = PublicationKeyHome::open(
        domain, Arc::new(MemoryKeyBucket::new(serving)), lineage_replica.clone(), rtdb_keys::keyrings::key_runtime(&effects),
    ).await.map_err(refused)?;
    let lineages = Arc::new(LineageSecrets::new(Arc::new(home), kms.clone()));
    Ok(RegionalKeyHome {
        serving: KeyHomeRecoveryKeys::new(serving.to_owned(), generations, lineages.clone())?,
        recovery: ReplicaRecoveryKeys::open(recovery.to_owned(), storage, replica, lineage_replica, kms, &effects)?,
        retirement: Arc::new(retirement),
        lineages,
    })
}
