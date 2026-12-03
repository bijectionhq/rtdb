//! Unit keys: one random key per incarnation key generation. It is sealed through the key service under that
//! generation and stored create-only beside the data, so destroying the generation leaves every unit sealed under it
//! unreadable. Only the holder creates one; a worker or a drill that finds none refuses `rtdb/unit-key-missing`.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_crypt::{Context, DataKey, KeyFailure, KeyService, open_in_generation, seal_record};
use rtdb_types::{MemoryBudget, MemoryReservation, kernel::KeyName};

use crate::{Error, ObjectKey, ObjectStore};

/// How long an unwrapped unit key serves before it is unwrapped again, which bounds how long a destroyed generation
/// still opens on a node that had cached it (DEC-E6's serving lease).
pub const UNIT_KEY_LEASE: Duration = Duration::from_secs(30);
const CACHED_KEYS: usize = 64;

struct Cached {
    key: Arc<DataKey>,
    until: Instant,
    _charge: Arc<MemoryReservation>,
}

/// The unit keys of the incarnations whose data lives in one store, with a bounded cache of the unwrapped ones.
pub struct UnitKeys {
    store: Arc<dyn ObjectStore>,
    service: Arc<dyn KeyService>,
    memory: Arc<MemoryBudget>,
    cache: parking_lot::Mutex<BTreeMap<KeyName, Cached>>,
    clock: Arc<dyn Fn() -> Instant + Send + Sync>,
}

/// The object `generation`'s unit key is stored as.
pub fn unit_key_object(generation: KeyName) -> crate::Result<ObjectKey> {
    ObjectKey::new(format!("unit-keys/{}/{:016x}", hex(&generation.domain.0), generation.generation))
}

/// The generation whose unit key `key` names, if it names one.
pub fn unit_key_generation(key: &ObjectKey) -> Option<KeyName> {
    let mut parts = key.as_str().strip_prefix("unit-keys/")?.split('/');
    let (incarnation, generation) = (parts.next()?, parts.next()?);
    if parts.next().is_some() || incarnation.len() != 64 || generation.len() != 16 {
        return None;
    }
    let mut domain = [0; 32];
    for (byte, pair) in domain.iter_mut().zip(incarnation.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(KeyName { domain: rtdb_types::kernel::Incarnation(domain), generation: u64::from_str_radix(generation, 16).ok()? })
}

/// Binds the sealed key to its incarnation and generation; the producer is domain-separated from every real one.
fn context(generation: KeyName) -> Context {
    let mut producer = ring::digest::Context::new(&ring::digest::SHA256);
    producer.update(b"rtdb/unit-key/v1");
    producer.update(&generation.domain.0);
    let mut digest = [0; 32];
    digest.copy_from_slice(producer.finish().as_ref());
    Context::Object { producer: digest, sequence: generation.generation }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl UnitKeys {
    pub fn new(store: Arc<dyn ObjectStore>, service: Arc<dyn KeyService>, memory: Arc<MemoryBudget>) -> Self {
        Self { store, service, memory, cache: parking_lot::Mutex::default(), clock: Arc::new(Instant::now) }
    }

    /// The same keys, timing the cache lease on `clock`.
    pub fn with_clock(self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) -> Self {
        Self { clock, ..self }
    }

    /// Stores `generation`'s unit key, which the key service must already hold; concurrent creators agree on the one
    /// stored first. Only the holder calls this, when it creates the generation.
    pub async fn create(&self, generation: KeyName) -> crate::Result<()> {
        let path = unit_key_object(generation)?;
        if self.store.head_fresh(&path).await.is_ok() {
            return Ok(());
        }
        let mut key = DataKey::new([0; 32]);
        SystemRandom::new().fill(key.as_mut_slice()).map_err(|_| Error::Task("No randomness for a unit key".into()))?;
        let sealed = seal_record(self.service.as_ref(), generation, context(generation), key.as_slice()).await
            .map_err(|error| Error::Remote { key: path.to_string(), message: error.to_string() })?;
        match self.store.put(&path, Bytes::from(sealed.into_bytes())).await {
            Ok(()) | Err(Error::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// `generation`'s unwrapped unit key; [`Error::UnitErased`] once the generation is destroyed.
    pub async fn key(&self, generation: KeyName) -> crate::Result<Arc<DataKey>> {
        Ok(self.lease(generation).await?.0)
    }

    /// The instant on the clock that times the cache's leases.
    pub fn now(&self) -> Instant { (self.clock)() }

    /// Forgets `generation`'s unwrapped key, so the next use unwraps it again.
    pub fn forget(&self, generation: KeyName) {
        self.cache.lock().remove(&generation);
    }

    /// [`Self::key`], with the end of the lease it is served under.
    pub async fn lease(&self, generation: KeyName) -> crate::Result<(Arc<DataKey>, Instant)> {
        let now = (self.clock)();
        if let Some(cached) = self.cache.lock().get(&generation).filter(|cached| cached.until > now) {
            return Ok((Arc::clone(&cached.key), cached.until));
        }
        let path = unit_key_object(generation)?;
        let sealed = match self.store.get_fresh(&path).await {
            Ok(sealed) => sealed,
            Err(Error::MissingObject(_)) => return Err(Error::UnitKeyMissing { key: path.to_string() }),
            Err(error) => return Err(error),
        };
        let key = match open_in_generation(self.service.as_ref(), generation, context(generation), &sealed).await {
            Ok(opened) => {
                let bytes: [u8; 32] = opened.bytes.as_slice().try_into()
                    .map_err(|_| Error::CorruptUnit { key: path.to_string(), reason: "A unit key is not 32 bytes".into() })?;
                Arc::new(DataKey::new(bytes))
            }
            Err(KeyFailure::Destroyed) => {
                self.cache.lock().remove(&generation);
                return Err(Error::UnitErased { key: path.to_string(), generation: generation.generation });
            }
            Err(KeyFailure::Unavailable(anomaly)) => return Err(Error::Remote { key: path.to_string(), message: anomaly.to_string() }),
            Err(failure) => return Err(Error::CorruptUnit { key: path.to_string(), reason: rtdb_types::Anomaly::from(failure).to_string() }),
        };
        let charge = self.memory.reserve(std::mem::size_of::<Cached>() + std::mem::size_of::<DataKey>())
            .map_err(|anomaly| Error::Task(anomaly.to_string()))?;
        let mut cache = self.cache.lock();
        cache.retain(|_, cached| cached.until > now);
        if cache.len() >= CACHED_KEYS
            && let Some(oldest) = cache.iter().min_by_key(|(_, cached)| cached.until).map(|(name, _)| *name)
        {
            cache.remove(&oldest);
        }
        let until = now + UNIT_KEY_LEASE;
        cache.insert(generation, Cached { key: Arc::clone(&key), until, _charge: charge });
        Ok((key, until))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_crypt::{KeyService as _, LocalKeyService};
    use rtdb_types::kernel::Incarnation;

    use super::*;
    use crate::MemoryStore;

    #[tokio::test]
    async fn concurrent_creators_agree_on_one_unit_key() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let service = Arc::new(LocalKeyService::default());
        let generation = KeyName { domain: Incarnation([5; 32]), generation: 1 };
        service.create(generation).await.unwrap();
        let memory = MemoryBudget::new(usize::MAX);
        let first = UnitKeys::new(Arc::clone(&store), service.clone(), Arc::clone(&memory));
        let second = UnitKeys::new(Arc::clone(&store), service, memory);
        let (created, raced) = tokio::join!(first.create(generation), second.create(generation));
        created.unwrap();
        raced.unwrap();
        assert_eq!(**first.key(generation).await.unwrap(), **second.key(generation).await.unwrap());
        assert_eq!(unit_key_generation(&unit_key_object(generation).unwrap()), Some(generation));
    }
}
