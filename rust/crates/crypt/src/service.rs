use std::{collections::BTreeMap, marker::PhantomData, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::{ErasureProfile, RetirementGrant}};

use crate::{DataKey, ServiceGeneration, aead, invalid_envelope, key_state};

/// What a key service guarantees (SPEC P5 `qualification()`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Qualification {
    /// A generation survives the loss of any one process or host.
    pub durable: bool,
    /// After `destroy` returns, no stored copy of the generation exists.
    pub irreversible_destroy: bool,
    /// The recovery-region replica holds every generation the primary holds,
    /// and destroys reach it before `destroy` returns.
    pub replica_in_step: bool,
}

impl Qualification {
    /// Nothing is guaranteed. A service reports this once its media drift.
    pub const DRIFTED: Self = Self {
        durable: false,
        irreversible_destroy: false,
        replica_in_step: false,
    };
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErasureRequirement {
    Irreversible,
    AllowUnqualified,
}

pub fn qualify_key_service(
    service: &dyn KeyService,
    durable_database: bool,
    requirement: ErasureRequirement,
) -> Result<ErasureProfile> {
    let qualification = service.qualification();
    if !durable_database || (qualification.durable && qualification.replica_in_step) {
        if qualification.irreversible_destroy {
            return Ok(ErasureProfile::Qualified);
        }
        if requirement == ErasureRequirement::AllowUnqualified {
            return Ok(ErasureProfile::NoIrreversibleGuarantee);
        }
    }
    Err(Anomaly::incorrect(
        "rtdb/key-service-unqualified",
        "The key service cannot meet this database's durability and erasure requirements",
    ))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Destroyed {
    pub generation: ServiceGeneration,
}

#[derive(Debug)]
pub enum KeyFailure {
    Destroyed,
    Unknown,
    Unavailable(Anomaly),
    InvalidEnvelope(Anomaly),
}

impl From<KeyFailure> for Anomaly {
    fn from(value: KeyFailure) -> Self {
        match value {
            KeyFailure::Destroyed => Anomaly::fault(
                "rtdb.crypt/generation-destroyed",
                "The key generation has been permanently destroyed",
            ),
            KeyFailure::Unknown => Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.crypt/unknown-generation",
                "The key generation is unknown to the key service",
            ),
            KeyFailure::Unavailable(error) | KeyFailure::InvalidEnvelope(error) => error,
        }
    }
}

#[async_trait]
pub trait KeyService: Send + Sync {
    fn qualification(&self) -> Qualification;

    fn max_wrapped_key_bytes(&self) -> Option<usize> {
        None
    }
    async fn create(&self, generation: ServiceGeneration) -> Result<()>;
    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>>;
    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure>;
    async fn destroyed(&self, generation: ServiceGeneration) -> Result<bool>;
}

#[async_trait]
pub(crate) trait RetirementBackend: KeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<Destroyed>;
}

/// The retirement capability the opener keeps before sharing the key service with readers and writers.
///
/// ```compile_fail
/// use rtdb_crypt::{KeyService, ServiceGeneration};
///
/// async fn destroy_without_retirement(service: &dyn KeyService, generation: ServiceGeneration) {
///     service.destroy(&generation).await.unwrap();
/// }
/// ```
pub struct KeyRetirement<G> {
    backend: Arc<dyn RetirementBackend>,
    grant: PhantomData<fn(&G)>,
}

impl<G: RetirementGrant> KeyRetirement<G> {
    pub(crate) fn for_service<S: RetirementBackend + 'static>(service: S) -> (Arc<S>, Self) {
        let service = Arc::new(service);
        let backend: Arc<dyn RetirementBackend> = service.clone();
        (service, Self { backend, grant: PhantomData })
    }

    pub async fn destroy(&self, grant: &G) -> Result<Destroyed> {
        self.backend.destroy_key(grant.condemned_key()).await
    }

    pub(crate) fn belongs_to(&self, service: &dyn KeyService) -> bool {
        let backend: &dyn KeyService = self.backend.as_ref();
        std::ptr::addr_eq(service, backend)
    }
}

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

#[derive(Default)]
pub struct LocalKeyService {
    keys: Mutex<BTreeMap<ServiceGeneration, Slot>>,
}

impl LocalKeyService {
    pub fn with_retirement<G: RetirementGrant>(self) -> (Arc<Self>, KeyRetirement<G>) {
        KeyRetirement::for_service(self)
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
                keys.insert(generation, Slot::Live(aead::random_key()?));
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
            aead::seal(master, context, &**key).map_err(KeyFailure::Unavailable)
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

    async fn destroyed(&self, generation: ServiceGeneration) -> Result<bool> {
        Ok(matches!(
            self.keys.lock().get(&generation),
            Some(Slot::Destroyed)
        ))
    }
}

#[async_trait]
impl RetirementBackend for LocalKeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<Destroyed> {
        let mut keys = self.keys.lock();
        match key_state::destroy(slot_state(keys.get(&generation))) {
            key_state::DestroyKey::WriteTombstone => {
                keys.insert(generation, Slot::Destroyed);
            }
            key_state::DestroyKey::AlreadyDestroyed => (),
        }
        Ok(Destroyed { generation })
    }
}

pub fn wrapped_data_key_size() -> Option<usize> {
    aead::sealed_size(std::mem::size_of::<[u8; 32]>())
}

pub fn wrap_with_key(master: &DataKey, key: &DataKey, context: &[u8]) -> Result<Vec<u8>> {
    aead::seal(master, context, &**key)
}

pub fn unwrap_wrapped_key(
    master: &DataKey,
    wrapped: &[u8],
    context: &[u8],
) -> std::result::Result<DataKey, KeyFailure> {
    let bytes = aead::open(master, context, wrapped).map_err(KeyFailure::InvalidEnvelope)?;
    bytes
        .as_slice()
        .try_into()
        .map(DataKey::new)
        .map_err(|_| KeyFailure::InvalidEnvelope(invalid_envelope()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erasure_qualification_cannot_waive_database_key_durability() {
        let service = LocalKeyService::default();
        assert_eq!(
            qualify_key_service(&service, false, ErasureRequirement::Irreversible).unwrap(),
            ErasureProfile::Qualified
        );
        assert!(qualify_key_service(&service, true, ErasureRequirement::AllowUnqualified).is_err());
    }
}
