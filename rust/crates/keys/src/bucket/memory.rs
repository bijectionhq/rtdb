//! Deterministic in-memory key media for the simulator, development and tests.

use crate::service::Qualification;
use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_value::error::Result;
use zeroize::Zeroizing;
use rtdb_seal::{KeyMaterial, NonceMode, Record, Sealed};
use super::{DomainMaterial, bind};

use super::{
    BucketKeyService, BucketPosture, DomainKey, EncryptionContext, KeyBucket, KeyPosture, Medium,
    StorageDomain,
};
use crate::random_key;

/// A key bucket. `set_posture` simulates drift.
pub struct MemoryBucket {
    posture: Mutex<BucketPosture>,
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl MemoryBucket {
    pub fn new(region: impl Into<String>) -> Self {
        Self {
            posture: Mutex::new(BucketPosture {
                region: region.into(),
                versioning_never_enabled: true,
                replication: false,
                object_lock: false,
            }),
            objects: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn set_posture(&self, posture: BucketPosture) {
        *self.posture.lock() = posture;
    }

    /// Every object name, for erasure inventories in tests and drills.
    pub fn names(&self) -> Vec<String> {
        self.objects.lock().keys().cloned().collect()
    }
}

#[async_trait]
impl KeyBucket for MemoryBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        Ok(self.posture.lock().clone())
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.lock().get(name).cloned())
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        let mut objects = self.objects.lock();
        if objects.contains_key(name) {
            return Ok(false);
        }
        objects.insert(name.to_owned(), bytes.to_vec());
        Ok(true)
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        self.objects.lock().insert(name.to_owned(), bytes.to_vec());
        Ok(())
    }
}

const MEMORY_KMS: &str = "rtdb/memory-kms/v1";

/// One region's replica of a multi-Region domain key. Replicas made by
/// `pair` share key material, as KMS multi-Region keys do.
pub struct MemoryDomainKey {
    entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    posture: Mutex<KeyPosture>,
    material: Arc<KeyMaterial<DomainMaterial>>,
}

impl MemoryDomainKey {
    pub fn pair(
        key_id: impl Into<String>,
        primary_region: impl Into<String>,
        replica_region: impl Into<String>,
        entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    ) -> Result<(Self, Self)> {
        let material = Arc::new(KeyMaterial::from_secret(random_key(entropy.as_ref())?));
        let key_id = key_id.into();
        let replica = |region: String| Self {
            posture: Mutex::new(KeyPosture {
                key_id: key_id.clone(),
                region,
                multi_region: true,
                enabled: true,
                symmetric: true,
            }),
            material: Arc::clone(&material),
            entropy: entropy.clone(),
        };
        Ok((replica(primary_region.into()), replica(replica_region.into())))
    }

    pub(crate) fn set_posture(&self, posture: KeyPosture) {
        *self.posture.lock() = posture;
    }
}

#[async_trait]
impl DomainKey for MemoryDomainKey {
    async fn posture(&self) -> Result<KeyPosture> {
        Ok(self.posture.lock().clone())
    }

    async fn encrypt(&self, plaintext: &[u8], context: &EncryptionContext) -> Result<Vec<u8>> {
        Ok(Record::seal(&self.material, &bind(MEMORY_KMS, context), NonceMode::Random(self.entropy.as_ref()), plaintext)?
            .into_bytes().to_vec())
    }

    async fn decrypt(
        &self,
        ciphertext: &[u8],
        context: &EncryptionContext,
    ) -> Result<Zeroizing<Vec<u8>>> {
        Record::open(&self.material, &bind(MEMORY_KMS, context), &Sealed::from_bytes(ciphertext.to_vec()))
    }
}

impl BucketKeyService {
    /// The in-memory `KeyService`: a `BucketKeyService` on two memory buckets
    /// and a memory multi-Region domain key. Nothing survives the process.
    pub async fn memory(domain: StorageDomain, effects: &rtdb_effects::Effects) -> Result<Self> {
        const PRIMARY: &str = "memory-primary";
        const REPLICA: &str = "memory-replica";
        let (primary_key, replica_key) =
            MemoryDomainKey::pair(format!("memory/{domain}"), PRIMARY, REPLICA, effects.entropy().clone())?;
        // Keys vanish with the process: nothing is durable, irreversible or replicated.
        Self::open_with_ceiling(
            domain,
            Medium {
                bucket: Arc::new(MemoryBucket::new(PRIMARY)),
                key: Arc::new(primary_key),
            },
            Medium {
                bucket: Arc::new(MemoryBucket::new(REPLICA)),
                key: Arc::new(replica_key),
            },
            Qualification { durable: false, irreversible_destroy: false, replica_in_step: false },
            effects,
        )
        .await
    }
}
