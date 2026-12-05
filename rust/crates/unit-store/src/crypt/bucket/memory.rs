//! Deterministic in-memory key media for the simulator, development and tests.

use crate::crypt::service::Qualification;
use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_value::error::Result;
use zeroize::Zeroizing;

use super::{
    BucketKeyService, BucketPosture, DomainKey, EncryptionContext, KeyBucket, KeyPosture, Medium,
    StorageDomain,
};
use crate::crypt::{DataKey, aead};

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

const MEMORY_KMS: &[u8] = b"rtdb/memory-kms/v1\0";

/// One region's replica of a multi-Region domain key. Replicas made by
/// `pair` share key material, as KMS multi-Region keys do.
pub struct MemoryDomainKey {
    posture: Mutex<KeyPosture>,
    material: Arc<DataKey>,
}

impl MemoryDomainKey {
    pub fn pair(
        key_id: impl Into<String>,
        primary_region: impl Into<String>,
        replica_region: impl Into<String>,
    ) -> Result<(Self, Self)> {
        let material = Arc::new(aead::random_key()?);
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
        };
        Ok((replica(primary_region.into()), replica(replica_region.into())))
    }

    pub(crate) fn set_posture(&self, posture: KeyPosture) {
        *self.posture.lock() = posture;
    }
}

/// The AEAD associated data for a KMS-style encryption context under `label`.
pub(super) fn bind(label: &[u8], context: &EncryptionContext) -> Vec<u8> {
    let mut bytes = label.to_vec();
    for (key, value) in context {
        bytes.extend_from_slice(key.as_bytes());
        bytes.push(0);
        bytes.extend_from_slice(value.as_bytes());
        bytes.push(0);
    }
    bytes
}

#[async_trait]
impl DomainKey for MemoryDomainKey {
    async fn posture(&self) -> Result<KeyPosture> {
        Ok(self.posture.lock().clone())
    }

    async fn encrypt(&self, plaintext: &[u8], context: &EncryptionContext) -> Result<Vec<u8>> {
        aead::seal(&self.material, &bind(MEMORY_KMS, context), plaintext)
    }

    async fn decrypt(
        &self,
        ciphertext: &[u8],
        context: &EncryptionContext,
    ) -> Result<Zeroizing<Vec<u8>>> {
        aead::open(&self.material, &bind(MEMORY_KMS, context), ciphertext)
    }
}

impl BucketKeyService {
    /// The in-memory `KeyService`: a `BucketKeyService` on two memory buckets
    /// and a memory multi-Region domain key. Nothing survives the process.
    pub async fn memory(domain: StorageDomain) -> Result<Self> {
        const PRIMARY: &str = "memory-primary";
        const REPLICA: &str = "memory-replica";
        let (primary_key, replica_key) =
            MemoryDomainKey::pair(format!("memory/{domain}"), PRIMARY, REPLICA)?;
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
        )
        .await
    }
}
