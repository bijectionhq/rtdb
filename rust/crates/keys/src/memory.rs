//! In-memory key service and optional publication keyrings (Pass O §3.2, I14-01).

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
#[cfg(feature = "key-home")]
use futures::FutureExt;
#[cfg(feature = "key-home")]
use keyhome::{KeyRuntime, MemoryKeyBucket, MemoryKms};
#[cfg(feature = "key-home")]
use crate::keyrings::{LineageSecrets, PublicationKeyHome, UnitKeyrings};
#[cfg(any(test, feature = "test-support"))]
use bijection_object_store::{Bucket, Objects as _};
use parking_lot::Mutex;
#[cfg(feature = "key-home")]
use rtdb_unit_contract::error::{Error, Result as BlobResult};
use crate::names::KeyName as ServiceGeneration;
use rtdb_value::error::Result;

use crate::{
    DataKey, GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, ServiceId, key_state,
    keyrings::KeyLeaseTime,
    random_key, unwrap_wrapped_key, wrap_with_key,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
use memory_step::{Refusal, Standing};

#[derive(Clone)]
enum Slot {
    Live(DataKey),
    Destroyed,
}

fn standing(slot: Option<&Slot>) -> Standing {
    memory_step::standing(slot.map(|slot| matches!(slot, Slot::Live(_))))
}

fn slot_state(slot: Option<&Slot>) -> key_state::KeyState {
    match standing(slot) {
        Standing::Absent => key_state::KeyState::Absent,
        Standing::Live => key_state::KeyState::Live,
        Standing::Destroyed => key_state::KeyState::Destroyed,
    }
}

/// Why a generation without a live key opens nothing.
fn refused(slot: Option<&Slot>) -> KeyFailure {
    match memory_step::refusal(slot.is_some()) {
        Refusal::Unknown => KeyFailure::Unknown,
        Refusal::Destroyed => KeyFailure::Destroyed,
    }
}

/// A wrapping key over memory media. The caller retains only the RTDB data key when forking a simulation.
#[cfg(feature = "key-home")]
pub fn memory_kms(master: &DataKey, entropy: Arc<dyn bijection_effects::Entropy>) -> Arc<crate::custody::DomainKey> {
    crate::custody::DomainKey::memory(master, entropy)
}

/// Isolated, unversioned media for memory cells, including their log registers.
#[cfg(feature = "key-home")]
pub fn memory_bucket(name: impl Into<String>) -> Arc<dyn bijection_object_store::Bucket> {
    Arc::new(MemoryKeyBucket::new(name))
}

/// Ordinary, always-compiled in-memory [`KeyService`] with no fault hooks.
///
/// A clone is another handle on the same keys, as each process of a memory cell opens its own service over the
/// cell's one set of key media.
#[derive(Clone)]
pub struct LocalKeyService {
    entropy: Arc<dyn bijection_effects::Entropy>,
    service_id: ServiceId,
    keys: Arc<Mutex<BTreeMap<ServiceGeneration, Slot>>>,
}

impl LocalKeyService {
    pub fn new(entropy: Arc<dyn bijection_effects::Entropy>) -> Self {
        Self { service_id: ServiceId::new(), entropy, keys: Arc::default() }
    }

    /// Forks an independent snapshot of all live and destroyed key generations under `entropy`,
    /// preserving the service identity so existing wrapped envelopes unwrap identically while
    /// future creates/destroys stay isolated between multiverse branches.
    pub fn fork_snapshot(&self, entropy: Arc<dyn bijection_effects::Entropy>) -> Self {
        let snapshot = self.keys.lock().clone();
        Self {
            entropy,
            service_id: self.service_id,
            keys: Arc::new(Mutex::new(snapshot)),
        }
    }

    pub fn with_retirement(self) -> (Arc<Self>, KeyRetirement) {
        KeyRetirement::for_provider(self, |service, generation| {
            Box::pin(service.destroy_key(generation))
        })
    }

    /// Simulates an already destroyed generation in an in-memory integration fixture.
    #[cfg(feature = "test-support")]
    pub async fn destroy_fixture_generation(&self, generation: ServiceGeneration) -> Result<()> {
        self.destroy_key(generation).await
    }

    fn with_key<T>(
        &self,
        generation: ServiceGeneration,
        operation: impl FnOnce(&DataKey) -> std::result::Result<T, KeyFailure>,
    ) -> std::result::Result<T, KeyFailure> {
        match self.keys.lock().get(&generation) {
            Some(Slot::Live(key)) => operation(key),
            slot => Err(refused(slot)),
        }
    }

    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()> {
        let mut keys = self.keys.lock();
        match key_state::destroy(slot_state(keys.get(&generation))) {
            key_state::DestroyKey::WriteTombstone => {
                keys.insert(generation, Slot::Destroyed);
            }
            key_state::DestroyKey::AlreadyDestroyed => (),
        }
        Ok(())
    }
}

#[async_trait]
impl KeyService for LocalKeyService {
    fn entropy(&self) -> &dyn bijection_effects::Entropy { self.entropy.as_ref() }

    fn service_id(&self) -> ServiceId {
        self.service_id
    }


    fn qualification(&self) -> Qualification {
        Qualification { replica_in_step: false }
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        let mut keys = self.keys.lock();
        match key_state::create(slot_state(keys.get(&generation))) {
            key_state::CreateKey::Provision => {
                keys.insert(generation, Slot::Live(random_key(self.entropy())?));
                Ok(())
            }
            key_state::CreateKey::AlreadyLive => Ok(()),
            key_state::CreateKey::RefuseDestroyed => Err(KeyFailure::Destroyed.into()),
        }
    }

    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>> {
        self.with_key(generation, |master| {
            wrap_with_key(master, key, context, self.entropy()).map_err(KeyFailure::Unavailable)
        })
        .map_err(Into::into)
    }

    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        self.with_key(generation, |master| {
            unwrap_wrapped_key(master, wrapped, context)
        })
    }

    async fn unwrap_to_lease(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<(DataKey, std::time::Duration), KeyFailure> {
        Ok((self.unwrap(generation, wrapped, context).await?, std::time::Duration::MAX))
    }

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        Ok(match standing(self.keys.lock().get(&generation)) {
            Standing::Absent => GenerationState::Absent,
            Standing::Live => GenerationState::Live,
            Standing::Destroyed => GenerationState::Destroyed,
        })
    }
}

/// A listable register bucket for tests that also need a head census.
#[cfg(any(test, feature = "test-support"))]
pub fn register_bucket(name: &str) -> Arc<dyn bijection_object_store::Bucket> {
    Arc::new(MemoryKeyBucket::new(name))
}

/// A bucket of a key home whose region a test puts out of reach.
#[cfg(any(test, feature = "test-support"))]
pub struct SeveredKeyBucket {
    pub bucket: MemoryKeyBucket,
    severed: std::sync::atomic::AtomicBool,
}

#[cfg(any(test, feature = "test-support"))]
impl SeveredKeyBucket {
    pub fn new(name: &str) -> Self {
        Self { bucket: MemoryKeyBucket::new(name), severed: std::sync::atomic::AtomicBool::new(false) }
    }

    /// While `severed`, the bucket does nothing and says [`bijection_object_store::RegisterError::Busy`].
    pub fn sever(&self, severed: bool) { self.severed.store(severed, std::sync::atomic::Ordering::SeqCst); }

    fn reached<'a, T: Send + 'a>(
        &'a self, answer: impl FnOnce() -> SeveredReply<'a, T> + Send + 'a,
    ) -> SeveredReply<'a, T> {
        if self.severed.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(bijection_object_store::RegisterError::Busy) });
        }
        answer()
    }
}

#[cfg(any(test, feature = "test-support"))]
type SeveredReply<'a, T> = futures::future::BoxFuture<'a, std::result::Result<T, bijection_object_store::RegisterError>>;

#[cfg(any(test, feature = "test-support"))]
impl bijection_object_store::Objects for SeveredKeyBucket {
    fn get<'a>(&'a self, path: &'a str) -> SeveredReply<'a, Option<(bytes::Bytes, bijection_object_store::Tag)>> {
        self.reached(move || self.bucket.get(path))
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: bijection_object_store::Condition,
    ) -> SeveredReply<'a, bijection_object_store::Tag> {
        self.reached(move || self.bucket.put_if(path, bytes, condition))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Bucket for SeveredKeyBucket {
    fn name(&self) -> &str { self.bucket.name() }

    fn versioning(&self) -> SeveredReply<'_, bijection_object_store::Versioning> { self.reached(|| self.bucket.versioning()) }

    fn list<'a>(&'a self, prefix: &'a str) -> SeveredReply<'a, bijection_object_store::BucketEntries> {
        self.reached(move || self.bucket.list(prefix))
    }

    fn list_page<'a>(&'a self, prefix: &'a str, after: Option<&'a str>, limit: usize) -> SeveredReply<'a, bijection_object_store::BucketListPage> {
        self.reached(move || self.bucket.list_page(prefix, after, limit))
    }
}

#[cfg(any(test, feature = "test-support"))]
/// Keyrings in an in-memory key home under an in-memory KMS.
pub fn memory_keyrings(clock: Arc<dyn KeyLeaseTime>) -> BlobResult<Arc<UnitKeyrings>> {
    memory_keyrings_on(clock, crate::keyrings::key_runtime(&rtdb_effects::system::effects()))
}

/// Use the supplied timeline and entropy for every operation on this memory key home.
#[cfg(feature = "key-home")]
pub fn memory_keyrings_on(clock: Arc<dyn KeyLeaseTime>, runtime: KeyRuntime) -> BlobResult<Arc<UnitKeyrings>> {
    let (home, kms) = memory_home("memory", runtime)?;
    let lineages = Arc::new(LineageSecrets::with_clock(home, kms, Arc::clone(&clock)));
    Ok(Arc::new(UnitKeyrings::with_clock(lineages, clock)))
}

#[cfg(feature = "key-home")]
fn memory_home(domain: &str, runtime: KeyRuntime) -> BlobResult<(Arc<PublicationKeyHome>, Arc<MemoryKms>)> {
    let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("primary")), Arc::new(MemoryKeyBucket::new("secondary")));
    // MemoryKeyBucket::versioning is an immediate read. Poll the ordinary
    // validated open once, including inside a driven task, without starting
    // another executor or silently accepting a pending validation.
    let entropy = runtime.entropy.clone();
    let home = PublicationKeyHome::open_in_memory(domain, primary, secondary, runtime)
        .now_or_never()
        .ok_or_else(|| Error::Task("Memory key home validation unexpectedly suspended".into()))?
        .map_err(|error| Error::Task(format!("The memory key home does not open: {error}")))?;
    let key = entropy.as_ref().draw_key().map_err(|_| Error::Task("key entropy unavailable".into()))?;
    let kms = Arc::new(MemoryKms::new(key, entropy));
    Ok((Arc::new(home), kms))
}

#[cfg(any(test, feature = "test-support"))]
/// Opens [`memory_keyrings`] on the boot clock for synchronous callers.
#[allow(clippy::expect_used, reason = "A memory bucket answers its first poll and has no fault to give. No deployment opens memory media.")]
pub fn boot_clock_keyrings() -> Arc<UnitKeyrings> {
    let runtime = KeyRuntime::host();
    memory_keyrings_on(crate::keyrings::key_lease_time(&runtime), runtime)
        .expect("a key home in memory opens")
}

/// The one lineage secret memory media key every lineage by: memory media hold no key home to derive it from.
/// `rtdb-deploy` never builds memory media, so no deployed lineage is keyed by it.
const MEMORY_LINEAGE_SECRET: [u8; 32] = [0x5a; 32];

/// The lineage keys of [`MEMORY_LINEAGE_SECRET`].
#[allow(clippy::expect_used, reason = "HKDF-SHA256 gives up to 8160 bytes, and no other key may stand in for this one.")]
pub fn lineage_keys() -> crate::lineage::LineageKeys {
    crate::lineage::LineageKeys::derive(&MEMORY_LINEAGE_SECRET).expect("the memory lineage secret derives a key")
}


/// The object-name key of [`MEMORY_LINEAGE_SECRET`].
#[allow(clippy::expect_used, reason = "HKDF-SHA256 gives up to 8160 bytes, and no other key may stand in for this one.")]
pub fn object_name_key() -> crate::lineage::ObjectNameKey {
    crate::lineage::ObjectNameKey::derive(&MEMORY_LINEAGE_SECRET).expect("the memory lineage secret derives a key")
}

/// The statistics seed of [`MEMORY_LINEAGE_SECRET`].
#[allow(clippy::expect_used, reason = "HKDF-SHA256 gives up to 8160 bytes, and no other key may stand in for this one.")]
pub fn stats_seed() -> rtdb_storage_encoding::id::StatsSeed {
    crate::lineage::derive_stats_seed(&MEMORY_LINEAGE_SECRET).expect("the memory lineage secret derives a seed")
}

/// The lineage secret source of memory media: every database's lineage secret is [`MEMORY_LINEAGE_SECRET`].
#[derive(Clone, Copy, Debug, Default)]
pub struct FixedLineageSecret;

impl crate::lineage::LineageSecret for FixedLineageSecret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<DataKey>> + Send + '_>> {
        Box::pin(async { Ok(DataKey::new(MEMORY_LINEAGE_SECRET)) })
    }
}

impl crate::lineage::LineageSecrets for FixedLineageSecret {
    fn of(&self, _database: [u8; 16]) -> Arc<dyn crate::lineage::LineageSecret> { Arc::new(Self) }
}

/// The lease clock of memory keyrings, moved by hand: memory media have no boot clock to read.
#[derive(Default)]
pub struct ManualLeaseClock(Mutex<std::time::Duration>);

impl ManualLeaseClock {
    pub fn advance(&self, by: std::time::Duration) {
        *self.0.lock() += by;
    }
}

impl KeyLeaseTime for ManualLeaseClock {
    fn now(&self) -> std::time::Duration {
        *self.0.lock()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_open_needs_no_inner_executor() {
        // A second futures executor on this thread would reject nested entry.
        futures::executor::block_on(async {
            let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
            assert_eq!(keys.now(), std::time::Duration::ZERO);
        });
    }

    #[test]
    fn a_manual_lease_clock_moves_only_when_advanced() {
        let clock = ManualLeaseClock::default();
        assert_eq!(KeyLeaseTime::now(&clock), std::time::Duration::ZERO);
        clock.advance(std::time::Duration::from_secs(3));
        assert_eq!(KeyLeaseTime::now(&clock), std::time::Duration::from_secs(3));
    }

    #[tokio::test]
    async fn a_clone_of_a_local_key_service_sees_the_keys_the_original_creates_and_destroys() {
        let original = LocalKeyService::new(rtdb_effects::system::entropy());
        let (opened, retirement) = original.clone().with_retirement();
        let generation = ServiceGeneration::token(rtdb_storage_encoding::coord::SpaceId([1; 32]), 7);
        original.create(generation).await.unwrap();
        assert_eq!(opened.state(generation).await.unwrap(), GenerationState::Live);
        retirement.destroy_generation(generation).await.unwrap();
        assert_eq!(original.state(generation).await.unwrap(), GenerationState::Destroyed);
    }

    #[test]
    fn memory_lineage_keys_are_one_fixed_derivation() {
        assert!(stats_seed() == stats_seed(), "every call derives the same seed from the one memory secret");
    }
}
