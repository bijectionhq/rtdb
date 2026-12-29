//! Deterministic in-memory key media for the simulator, development and tests.

#[path = "memory_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;

use rtdb_value::error::public;
use crate::service::Qualification;
use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_value::error::{Anomaly, Kind, Result, UnavailableKind};
use rtdb_seal::{KeyMaterial, NonceMode, Record, Sealed};
use super::{DomainMaterial, bind};

use crate::{bucket::{BucketKeyService, Medium}, keystore::{KeyPosture, Keystore, WrapContext}, media::{BucketPosture, KeyBucket}};
use rtdb_domain::storage_domain::StorageDomain;
use crate::{DataKey, KeyFailure, data_key, random_key};

/// How a replace fails at a bucket that other writers and a network stand before.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReplaceFault {
    /// Another writer came first. The object keeps its bytes.
    Contended,
    /// The object has the new bytes, and the caller does not hear of it.
    ReplyLost,
}

/// A key bucket. In tests, `set_posture` simulates drift and `fail_next_replace` a replace that does not succeed.
pub struct MemoryBucket {
    posture: Mutex<BucketPosture>,
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    #[cfg(test)]
    replace_fault: Mutex<Option<ReplaceFault>>,
    #[cfg(test)]
    posture_lost: std::sync::atomic::AtomicBool,
}

impl MemoryBucket {
    pub fn new(region: impl Into<String>) -> Self {
        let (versioning_never_enabled, replication, object_lock) = memory_step::bucket_flags();
        Self {
            posture: Mutex::new(BucketPosture {
                region: region.into(),
                versioning_never_enabled,
                replication,
                object_lock,
                object_store: None,
            }),
            objects: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            replace_fault: Mutex::new(None),
            #[cfg(test)]
            posture_lost: Default::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_posture(&self, posture: BucketPosture) {
        *self.posture.lock() = posture;
    }

    /// Whether its region is out of reach for whoever asks for its settings.
    #[cfg(test)]
    pub(crate) fn lose_posture(&self, lost: bool) {
        self.posture_lost.store(lost, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_replace(&self, fault: ReplaceFault) {
        *self.replace_fault.lock() = Some(fault);
    }

    /// Every object name, for erasure inventories in tests and drills.
    pub fn names(&self) -> Vec<String> {
        self.objects.lock().keys().cloned().collect()
    }
}

#[async_trait]
impl KeyBucket for MemoryBucket {
    async fn posture(&self) -> Result<BucketPosture> {
        #[cfg(test)]
        if self.posture_lost.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The key bucket is out of reach"));
        }
        Ok(self.posture.lock().clone())
    }

    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        Ok(memory_step::read_bytes(self.objects.lock().get(name)))
    }

    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool> {
        let mut objects = self.objects.lock();
        let Some(value) = memory_step::create_bytes(objects.contains_key(name), bytes) else {
            return Ok(false);
        };
        objects.insert(name.to_owned(), value);
        Ok(true)
    }

    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        #[cfg(test)]
        let fault = self.replace_fault.lock().take();
        #[cfg(test)]
        if fault == Some(ReplaceFault::Contended) {
            return Err(Anomaly::from_code(
                Kind::Busy(rtdb_value::error::BusyKind::Busy).code(),
                "The key bucket is contended",
            ));
        }
        self.objects.lock().insert(name.to_owned(), memory_step::object_bytes(bytes));
        #[cfg(test)]
        if fault == Some(ReplaceFault::ReplyLost) {
            return Err(Anomaly::from_code(
                public::OUTCOME_UNKNOWN.code(),
                "The key bucket write has an unknown outcome",
            ));
        }
        Ok(())
    }
}

const MEMORY_KMS: &str = "rtdb/memory-kms/v1";

/// A keystore that holds one region's replica of a multi-Region domain key. Replicas made by
/// `pair` share key material, as KMS multi-Region keys do.
pub struct MemoryKeystore {
    entropy: Arc<dyn bijection_effects::Entropy>,
    posture: Mutex<KeyPosture>,
    material: Arc<KeyMaterial<DomainMaterial>>,
}

impl MemoryKeystore {
    pub fn pair(
        key_id: impl Into<String>,
        primary_region: impl Into<String>,
        replica_region: impl Into<String>,
        entropy: Arc<dyn bijection_effects::Entropy>,
    ) -> Result<(Self, Self)> {
        let material = Arc::new(KeyMaterial::from_secret(random_key(entropy.as_ref())?));
        let key_id = key_id.into();
        let (multi_region, enabled, symmetric) = memory_step::replica_flags();
        let replica = |region: String| Self {
            posture: Mutex::new(KeyPosture {
                key_id: key_id.clone(),
                region,
                multi_region,
                enabled,
                symmetric,
            }),
            material: Arc::clone(&material),
            entropy: entropy.clone(),
        };
        Ok((replica(primary_region.into()), replica(replica_region.into())))
    }

    #[cfg(test)]
    pub(crate) fn set_posture(&self, posture: KeyPosture) {
        *self.posture.lock() = posture;
    }

    /// A disabled key neither wraps nor unwraps, as in KMS.
    fn require_enabled(&self) -> Result<()> {
        if !memory_step::key_disabled(self.posture.lock().enabled) {
            return Ok(());
        }
        Err(Anomaly::from_code(
            Kind::Unavailable(UnavailableKind::Unavailable).code(),
            "The domain key is disabled",
        ))
    }
}

#[async_trait]
impl Keystore for MemoryKeystore {
    async fn posture(&self) -> Result<KeyPosture> {
        Ok(self.posture.lock().clone())
    }

    async fn wrap(&self, key: &DataKey, context: &WrapContext) -> Result<Vec<u8>> {
        self.require_enabled()?;
        Ok(Record::seal(&self.material, &bind(MEMORY_KMS, context), NonceMode::Random(self.entropy.as_ref()), key.as_slice())?
            .into_bytes().to_vec())
    }

    async fn unwrap(&self, wrapped: &[u8], context: &WrapContext) -> std::result::Result<DataKey, KeyFailure> {
        self.require_enabled().map_err(KeyFailure::Unavailable)?;
        let opened = Record::open(&self.material, &bind(MEMORY_KMS, context), &Sealed::from_bytes(wrapped.to_vec()))
            .map_err(KeyFailure::Unavailable)?;
        data_key(opened.as_slice())
    }
}

impl BucketKeyService {
    /// The in-memory `KeyService`: a `BucketKeyService` on two memory buckets
    /// and a memory multi-Region domain key. Nothing survives the process.
    pub async fn memory(domain: StorageDomain, effects: &rtdb_effects::Effects) -> Result<Self> {
        const PRIMARY: &str = "memory-primary";
        const REPLICA: &str = "memory-replica";
        let (primary_key, replica_key) =
            MemoryKeystore::pair(format!("memory/{domain}"), PRIMARY, REPLICA, effects.entropy().clone())?;
        Self::open_with_ceiling(
            domain,
            Medium {
                bucket: Arc::new(MemoryBucket::new(PRIMARY)),
                keystore: Arc::new(primary_key),
            },
            Medium {
                bucket: Arc::new(MemoryBucket::new(REPLICA)),
                keystore: Arc::new(replica_key),
            },
            Qualification { replica_in_step: memory_step::replica_in_step() },
            effects,
        )
        .await
    }
}
