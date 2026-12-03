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

#[derive(Default)]
struct KeyCache {
    keys: BTreeMap<KeyName, Cached>,
    openings: BTreeMap<KeyName, PendingKey>,
}

#[derive(Default)]
struct PendingKey {
    identity: Arc<()>,
    count: usize,
}

/// Releases the generation's registration when an unwrap finishes or is cancelled.
struct KeyOpening<'a> {
    cache: &'a parking_lot::Mutex<KeyCache>,
    generation: KeyName,
    identity: Arc<()>,
}

impl KeyOpening<'_> {
    fn current(&self, cache: &KeyCache) -> bool {
        cache
            .openings
            .get(&self.generation)
            .is_some_and(|pending| Arc::ptr_eq(&self.identity, &pending.identity))
    }
}

impl Drop for KeyOpening<'_> {
    fn drop(&mut self) {
        let mut cache = self.cache.lock();
        let Some(pending) = cache.openings.get_mut(&self.generation) else {
            return;
        };
        if !Arc::ptr_eq(&self.identity, &pending.identity) {
            return;
        }
        pending.count -= 1;
        if pending.count == 0 {
            cache.openings.remove(&self.generation);
        }
    }
}

/// The unit keys of the incarnations whose data lives in one store, with a bounded cache of the unwrapped ones.
pub struct UnitKeys {
    store: Arc<dyn ObjectStore>,
    service: Arc<dyn KeyService>,
    memory: Arc<MemoryBudget>,
    cache: parking_lot::Mutex<KeyCache>,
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

    /// Forgets `generation`'s unwrapped key and invalidates its in-flight cache fills.
    pub fn forget(&self, generation: KeyName) {
        let mut cache = self.cache.lock();
        cache.keys.remove(&generation);
        cache.openings.remove(&generation);
    }

    /// [`Self::key`], with the end of the lease it is served under.
    pub async fn lease(&self, generation: KeyName) -> crate::Result<(Arc<DataKey>, Instant)> {
        let mut retried_expiry = false;
        loop {
            let (opening, until) = {
                let mut cache = self.cache.lock();
                let now = self.now();
                if let Some(cached) = cache
                    .keys
                    .get(&generation)
                    .filter(|cached| cached.until > now)
                {
                    return Ok((Arc::clone(&cached.key), cached.until));
                }
                let pending = cache.openings.entry(generation).or_default();
                pending.count += 1;
                (
                    KeyOpening {
                        cache: &self.cache,
                        generation,
                        identity: Arc::clone(&pending.identity),
                    },
                    now + UNIT_KEY_LEASE,
                )
            };
            let key = self.open(generation).await?;
            let charge = self
                .memory
                .reserve(std::mem::size_of::<Cached>() + std::mem::size_of::<DataKey>());
            let mut cache = self.cache.lock();
            if !opening.current(&cache) {
                continue;
            }
            let completed_at = self.now();
            if completed_at >= until {
                if retried_expiry {
                    return Err(Error::Remote {
                        key: unit_key_object(generation)?.to_string(),
                        message: "The provider did not open the unit key within its serving lease"
                            .into(),
                    });
                }
                retried_expiry = true;
                continue;
            }
            let charge = charge.map_err(|anomaly| Error::Task(anomaly.to_string()))?;
            cache.keys.retain(|_, cached| cached.until > completed_at);
            if cache.keys.len() >= CACHED_KEYS
                && let Some(oldest) = cache
                    .keys
                    .iter()
                    .min_by_key(|(_, cached)| cached.until)
                    .map(|(name, _)| *name)
            {
                cache.keys.remove(&oldest);
            }
            cache.keys.insert(
                generation,
                Cached {
                    key: Arc::clone(&key),
                    until,
                    _charge: charge,
                },
            );
            return Ok((key, until));
        }
    }

    async fn open(&self, generation: KeyName) -> crate::Result<Arc<DataKey>> {
        let path = unit_key_object(generation)?;
        let sealed = match self.store.get_fresh(&path).await {
            Ok(sealed) => sealed,
            Err(Error::MissingObject(_)) => return Err(Error::UnitKeyMissing { key: path.to_string() }),
            Err(error) => return Err(error),
        };
        match open_in_generation(
            self.service.as_ref(),
            generation,
            context(generation),
            &sealed,
        )
        .await
        {
            Ok(opened) => {
                let bytes: [u8; 32] = opened.bytes.as_slice().try_into()
                    .map_err(|_| Error::CorruptUnit { key: path.to_string(), reason: "A unit key is not 32 bytes".into() })?;
                Ok(Arc::new(DataKey::new(bytes)))
            }
            Err(KeyFailure::Destroyed) => {
                self.forget(generation);
                Err(Error::UnitErased {
                    key: path.to_string(),
                    generation: generation.generation,
                })
            }
            Err(KeyFailure::Unavailable(anomaly)) => Err(Error::Remote {
                key: path.to_string(),
                message: anomaly.to_string(),
            }),
            Err(failure) => Err(Error::CorruptUnit {
                key: path.to_string(),
                reason: rtdb_types::Anomaly::from(failure).to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_crypt::{Destroyed, DestructionGrant, LocalKeyService, Qualification};
    use rtdb_types::kernel::Incarnation;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    use super::*;
    use crate::MemoryStore;

    #[derive(Default)]
    struct PausedUnwrap {
        inner: LocalKeyService,
        opened: Notify,
        resume: Notify,
        successful_opens: AtomicUsize,
        pause_count: usize,
    }

    impl PausedUnwrap {
        fn pausing_first(pause_count: usize) -> Self {
            Self {
                pause_count,
                ..Self::default()
            }
        }
    }

    #[async_trait::async_trait]
    impl KeyService for PausedUnwrap {
        fn qualification(&self) -> Qualification {
            self.inner.qualification()
        }

        async fn create(&self, generation: KeyName) -> rtdb_types::Result<()> {
            self.inner.create(generation).await
        }

        async fn wrap(
            &self,
            generation: KeyName,
            key: &DataKey,
            context: &[u8],
        ) -> rtdb_types::Result<Vec<u8>> {
            self.inner.wrap(generation, key, context).await
        }

        async fn unwrap(
            &self,
            generation: KeyName,
            wrapped: &[u8],
            context: &[u8],
        ) -> Result<DataKey, KeyFailure> {
            let key = self.inner.unwrap(generation, wrapped, context).await?;
            if self.successful_opens.fetch_add(1, Ordering::Relaxed) < self.pause_count {
                self.opened.notify_one();
                self.resume.notified().await;
            }
            Ok(key)
        }

        async fn destroy(&self, grant: &DestructionGrant) -> rtdb_types::Result<Destroyed> {
            self.inner.destroy(grant).await
        }

        async fn destroyed(&self, generation: KeyName) -> rtdb_types::Result<bool> {
            self.inner.destroyed(generation).await
        }
    }

    #[tokio::test]
    async fn concurrent_creators_agree_on_one_unit_key() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let service = Arc::new(LocalKeyService::default());
        let generation = KeyName {
            domain: Incarnation([5; 32]),
            generation: 1,
        };
        service.create(generation).await.unwrap();
        let memory = MemoryBudget::new(usize::MAX);
        let first = UnitKeys::new(Arc::clone(&store), service.clone(), Arc::clone(&memory));
        let second = UnitKeys::new(Arc::clone(&store), service, memory);
        let (created, raced) = tokio::join!(first.create(generation), second.create(generation));
        created.unwrap();
        raced.unwrap();
        assert_eq!(
            **first.key(generation).await.unwrap(),
            **second.key(generation).await.unwrap()
        );
        assert_eq!(
            unit_key_generation(&unit_key_object(generation).unwrap()),
            Some(generation)
        );
    }

    #[tokio::test]
    async fn a_provider_unwrap_delayed_past_local_revocation_cannot_restore_the_key() {
        let store = Arc::new(MemoryStore::default());
        let service = Arc::new(PausedUnwrap::pausing_first(1));
        let generation = KeyName {
            domain: Incarnation([5; 32]),
            generation: 1,
        };
        service.create(generation).await.unwrap();
        let keys = Arc::new(UnitKeys::new(
            store,
            service.clone(),
            MemoryBudget::new(1 << 20),
        ));
        keys.create(generation).await.unwrap();

        let opening = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.lease(generation).await }
        });
        service.opened.notified().await;
        service
            .destroy(&crate::reclaim::test_grants::condemn(generation))
            .await
            .unwrap();
        keys.forget(generation);
        service.resume.notify_one();

        assert!(matches!(
            opening.await.unwrap(),
            Err(Error::UnitErased { generation: 1, .. })
        ));
        let cache = keys.cache.lock();
        assert!(cache.keys.is_empty());
        assert!(cache.openings.is_empty());
    }

    #[tokio::test]
    async fn an_erased_generation_does_not_invalidate_an_unrelated_unwrap() {
        let store = Arc::new(MemoryStore::default());
        let service = Arc::new(PausedUnwrap::pausing_first(1));
        let healthy = KeyName {
            domain: Incarnation([5; 32]),
            generation: 1,
        };
        let erased = KeyName {
            generation: 2,
            ..healthy
        };
        service.create(healthy).await.unwrap();
        service.create(erased).await.unwrap();
        let keys = Arc::new(UnitKeys::new(
            store,
            service.clone(),
            MemoryBudget::new(1 << 20),
        ));
        keys.create(healthy).await.unwrap();
        keys.create(erased).await.unwrap();
        service
            .destroy(&crate::reclaim::test_grants::condemn(erased))
            .await
            .unwrap();

        let opening = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.lease(healthy).await }
        });
        service.opened.notified().await;
        assert!(matches!(
            keys.lease(erased).await,
            Err(Error::UnitErased { generation: 2, .. })
        ));
        service.resume.notify_one();

        assert!(opening.await.unwrap().is_ok());
        assert_eq!(service.successful_opens.load(Ordering::Relaxed), 1);
        assert!(keys.cache.lock().openings.is_empty());
    }

    #[tokio::test]
    async fn an_unwrap_at_its_lease_end_observes_remote_destruction_even_at_budget_limit() {
        let store = Arc::new(MemoryStore::default());
        let service = Arc::new(PausedUnwrap::pausing_first(1));
        let generation = KeyName {
            domain: Incarnation([5; 32]),
            generation: 1,
        };
        service.create(generation).await.unwrap();
        let started_at = Instant::now();
        let now = Arc::new(parking_lot::Mutex::new(started_at));
        let clock = Arc::clone(&now);
        let keys = Arc::new(
            UnitKeys::new(store, service.clone(), MemoryBudget::new(0))
                .with_clock(Arc::new(move || *clock.lock())),
        );
        keys.create(generation).await.unwrap();

        let opening = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.lease(generation).await }
        });
        service.opened.notified().await;
        service
            .destroy(&crate::reclaim::test_grants::condemn(generation))
            .await
            .unwrap();
        *now.lock() = started_at + UNIT_KEY_LEASE;
        service.resume.notify_one();

        assert!(matches!(
            opening.await.unwrap(),
            Err(Error::UnitErased { generation: 1, .. })
        ));
        let cache = keys.cache.lock();
        assert!(cache.keys.is_empty());
        assert!(cache.openings.is_empty());
    }

    #[tokio::test]
    async fn two_expired_unwraps_return_a_retryable_provider_error() {
        let store = Arc::new(MemoryStore::default());
        let service = Arc::new(PausedUnwrap::pausing_first(2));
        let generation = KeyName {
            domain: Incarnation([5; 32]),
            generation: 1,
        };
        service.create(generation).await.unwrap();
        let started_at = Instant::now();
        let now = Arc::new(parking_lot::Mutex::new(started_at));
        let clock = Arc::clone(&now);
        let keys = Arc::new(
            UnitKeys::new(store, service.clone(), MemoryBudget::new(0))
                .with_clock(Arc::new(move || *clock.lock())),
        );
        keys.create(generation).await.unwrap();

        let mut opening = tokio::spawn({
            let keys = Arc::clone(&keys);
            async move { keys.lease(generation).await }
        });
        for elapsed in [UNIT_KEY_LEASE, UNIT_KEY_LEASE * 2] {
            tokio::select! {
                _ = service.opened.notified() => {}
                _ = &mut opening => panic!("The caller resolved before the provider replied twice"),
            }
            *now.lock() = started_at + elapsed;
            service.resume.notify_one();
        }

        assert!(matches!(opening.await.unwrap(), Err(Error::Remote { .. })));
        assert_eq!(service.successful_opens.load(Ordering::Relaxed), 2);
        let cache = keys.cache.lock();
        assert!(cache.keys.is_empty());
        assert!(cache.openings.is_empty());
    }
}
