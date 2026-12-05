use std::{future::Future, marker::PhantomData, pin::Pin, sync::Arc};

use async_trait::async_trait;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::kernel::{ErasureProfile, RetirementGrant}};

use {crate::crypt::{DataKey, aead, invalid_envelope}, rtdb_budget::kernel::KeyName as ServiceGeneration};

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

type RetirementFuture<'a> = Pin<Box<dyn Future<Output = Result<Destroyed>> + Send + 'a>>;

/// The retirement capability the opener keeps before sharing the key service with readers and writers.
///
/// ```compile_fail
/// use crate::crypt::{KeyService, ServiceGeneration};
///
/// async fn destroy_without_retirement(service: &dyn KeyService, generation: ServiceGeneration) {
///     service.destroy(&generation).await.unwrap();
/// }
/// ```
pub struct KeyRetirement<G> {
    service: Arc<dyn KeyService>,
    destroy_key: Box<dyn Fn(ServiceGeneration) -> RetirementFuture<'static> + Send + Sync>,
    grant: PhantomData<fn(&G)>,
}

impl<G: RetirementGrant> KeyRetirement<G> {
    pub(crate) fn for_service<S: RetirementBackend + 'static>(service: S) -> (Arc<S>, Self) {
        Self::for_provider(service, |service, generation| service.destroy_key(generation))
    }

    /// Opens a provider and separates its grant-checked retirement capability before sharing the service.
    pub fn for_provider<S: KeyService + 'static>(
        service: S,
        destroy: for<'a> fn(&'a S, ServiceGeneration) -> RetirementFuture<'a>,
    ) -> (Arc<S>, Self) {
        let service = Arc::new(service);
        let provider = Arc::clone(&service);
        let destroy_key = Box::new(move |generation| {
            let provider = Arc::clone(&provider);
            let result: RetirementFuture<'static> = Box::pin(async move { destroy(&provider, generation).await });
            result
        });
        let retirement = Self { service: service.clone(), destroy_key, grant: PhantomData };
        (service, retirement)
    }

    pub async fn destroy(&self, grant: &G) -> Result<Destroyed> {
        (self.destroy_key)(grant.condemned_key()).await
    }

    pub(crate) fn belongs_to(&self, service: &dyn KeyService) -> bool {
        std::ptr::addr_eq(service, self.service.as_ref())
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
    use crate::crypt::local_key_service::LocalKeyService;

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
