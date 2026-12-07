//! Always-compiled in-memory key service and memory keyrings (Pass O §3.2, I14-01).

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use keyhome::{BootClock, Key32, KeyBucket, KeyHome, LineageSecrets, MemoryKeyBucket, MemoryKms};
use parking_lot::Mutex;
use rtdb_blob::error::{Error, Result as BlobResult};
use rtdb_budget::kernel::{KeyName as ServiceGeneration, RetirementGrant};
use rtdb_value::error::Result;

use crate::{
    DataKey, GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, key_state,
    keyrings::{LeaseClock, UnitKeyrings},
    random_key, unwrap_wrapped_key, wrap_with_key, wrapped_data_key_size,
};

enum Slot {
    Live(DataKey),
    Destroyed,
}

fn slot_state(slot: Option<&Slot>) -> key_state::KeyState {
    match slot {
        None => key_state::KeyState::Absent,
        Some(Slot::Live(_)) => key_state::KeyState::Live,
        Some(Slot::Destroyed) => key_state::KeyState::Destroyed,
    }
}

/// Ordinary, always-compiled in-memory [`KeyService`] with no fault hooks.
#[derive(Default)]
pub struct LocalKeyService {
    keys: Mutex<BTreeMap<ServiceGeneration, Slot>>,
}

impl LocalKeyService {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_retirement<G: RetirementGrant>(self) -> (Arc<Self>, KeyRetirement<G>) {
        KeyRetirement::for_provider(self, |service, generation| {
            Box::pin(service.destroy_key(generation))
        })
    }

    fn with_key<T>(
        &self,
        generation: ServiceGeneration,
        operation: impl FnOnce(&DataKey) -> std::result::Result<T, KeyFailure>,
    ) -> std::result::Result<T, KeyFailure> {
        match self.keys.lock().get(&generation) {
            Some(Slot::Live(key)) => operation(key),
            Some(Slot::Destroyed) => Err(KeyFailure::Destroyed),
            None => Err(KeyFailure::Unknown),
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
    fn max_wrapped_key_bytes(&self) -> Option<usize> {
        wrapped_data_key_size()
    }

    fn qualification(&self) -> Qualification {
        Qualification {
            durable: false,
            irreversible_destroy: true,
            replica_in_step: false,
        }
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        let mut keys = self.keys.lock();
        match key_state::create(slot_state(keys.get(&generation))) {
            key_state::CreateKey::Provision => {
                keys.insert(generation, Slot::Live(random_key()?));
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
            wrap_with_key(master, key, context).map_err(KeyFailure::Unavailable)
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

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        Ok(match self.keys.lock().get(&generation) {
            None => GenerationState::Absent,
            Some(Slot::Live(_)) => GenerationState::Live,
            Some(Slot::Destroyed) => GenerationState::Destroyed,
        })
    }
}

/// Keyrings in an in-memory key home under an in-memory KMS.
pub async fn memory_keyrings(clock: Arc<dyn LeaseClock>) -> BlobResult<Arc<UnitKeyrings>> {
    let (primary, secondary): (Arc<dyn KeyBucket>, Arc<dyn KeyBucket>) = (
        Arc::new(MemoryKeyBucket::new("primary")),
        Arc::new(MemoryKeyBucket::new("secondary")),
    );
    let home = KeyHome::open("memory", primary, secondary)
        .await
        .map_err(|error| Error::Task(format!("The memory key home does not open: {error}")))?;
    let kms = Arc::new(MemoryKms::new(
        Key32::random().map_err(|error| Error::Task(error.to_string()))?,
    ));
    let lineages = Arc::new(LineageSecrets::with_clock(
        Arc::new(home),
        kms,
        Arc::clone(&clock),
    ));
    Ok(Arc::new(UnitKeyrings::with_clock(lineages, clock)))
}

/// Opens [`memory_keyrings`] on the boot clock for synchronous callers.
pub fn boot_clock_keyrings() -> Arc<UnitKeyrings> {
    futures::executor::block_on(memory_keyrings(Arc::new(BootClock)))
        .expect("a key home in memory opens")
}
