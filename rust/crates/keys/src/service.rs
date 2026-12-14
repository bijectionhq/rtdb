use std::{future::Future, pin::Pin, sync::Arc};

use async_trait::async_trait;
use crate::names::{ErasureProfile, KeyName as ServiceGeneration};
use rtdb_effects::deterministic::{CallSite, Consultation, ProcessIdentity};
use rtdb_value::error::{Anomaly, Result};

use rtdb_effects::{Entropy, system::SystemEffects};
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use zeroize::Zeroizing;

pub type DataKey = Zeroizing<[u8; 32]>;

pub fn random_key() -> Result<DataKey> {
    let mut key = DataKey::new([0; 32]);
    SystemEffects.fill_bytes(key.as_mut())?;
    Ok(key)
}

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
    Err(Anomaly::from_code(
        crate::errors::KEY_SERVICE_UNQUALIFIED,
        "The key service cannot meet this database's durability and erasure requirements",
    ))
}

/// Three-way point state of a generation in a [`KeyService`] (Pass L X13-g'').
///
/// Distinguishes `Destroyed` from `Absent` so [`crate::database_keys::DatabaseKeys`] can enforce
/// dense generation minting and terminate `destroy_series` without any listing method.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GenerationState {
    Live,
    /// Destroyed in the serving region, while the recovery region may still hold a readable copy: a destruction that
    /// failed after the serving region took it. It is not destroyed until a destroy reaches every region.
    Destroying,
    /// Destroyed in every region.
    Destroyed,
    Absent,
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
            KeyFailure::Destroyed => Anomaly::from_code(
                crate::errors::GENERATION_DESTROYED,
                "The key generation has been permanently destroyed",
            ),
            KeyFailure::Unknown => Anomaly::from_code(
                crate::errors::UNKNOWN_GENERATION,
                "The key generation is unknown to the key service",
            ),
            KeyFailure::Unavailable(error) | KeyFailure::InvalidEnvelope(error) => error,
        }
    }
}

/// Process-local identity of one key service, shared by its handles and decorators.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServiceId(u64);

impl ServiceId {
    pub fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("key service identities exhausted");
        Self(id)
    }
}

impl Default for ServiceId {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
pub trait KeyService: Send + Sync {
    /// A decorator returns the identity of the provider it delegates to.
    fn service_id(&self) -> ServiceId;

    fn qualification(&self) -> Qualification;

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

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState>;
}

#[async_trait]
pub(crate) trait RetirementBackend: KeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()>;
}

type RetirementFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// Deterministic key-media fault decorator built by the key crate (Pass L X13-p'').
///
/// Used both by [`KeyRetirement::faulty`] (re-binding the compared service while keeping destroy
/// on the undecorated provider) and by pass O for its `Shared` key-service arm.
pub struct FaultyKeyService {
    inner: Arc<dyn KeyService>,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl FaultyKeyService {
    pub fn new(
        inner: Arc<dyn KeyService>,
        consultation: Consultation,
        process: ProcessIdentity,
    ) -> Self {
        Self { inner, consultation, process }
    }

    async fn before(&self, operation: &'static str, generation: ServiceGeneration) -> Result<bool> {
        let site = CallSite::new("key-service", operation, format!("gen-{}", generation.generation));
        self.consultation.consult_call_async(&self.process, &site).await
    }

    fn lost_ack(operation: &'static str) -> Anomaly {
        Anomaly::from_code(
            crate::errors::KEY_SERVICE_ACK_LOST,
            format!("Deterministic fault lost key-service {operation} acknowledgement"),
        )
    }
}

#[async_trait]
impl KeyService for FaultyKeyService {
    fn service_id(&self) -> ServiceId {
        self.inner.service_id()
    }

    fn qualification(&self) -> Qualification {
        self.inner.qualification()
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        let lose_ack = self.before("create", generation).await?;
        self.inner.create(generation).await?;
        if lose_ack {
            return Err(Self::lost_ack("create"));
        }
        Ok(())
    }

    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>> {
        let lose_ack = self.before("wrap", generation).await?;
        let wrapped = self.inner.wrap(generation, key, context).await?;
        if lose_ack {
            return Err(Self::lost_ack("wrap"));
        }
        Ok(wrapped)
    }

    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        let lose_ack = self.before("unwrap", generation).await.map_err(KeyFailure::Unavailable)?;
        let key = self.inner.unwrap(generation, wrapped, context).await?;
        if lose_ack {
            return Err(KeyFailure::Unavailable(Self::lost_ack("unwrap")));
        }
        Ok(key)
    }

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        let lose_ack = self.before("state", generation).await?;
        let state = self.inner.state(generation).await?;
        if lose_ack {
            return Err(Self::lost_ack("state"));
        }
        Ok(state)
    }
}

/// The non-`Clone` retirement capability separated at open for pass D's `Disposer` alone
/// (Pass L X13, X13-g'', X13-p / X13-p' / X13-p'').
///
/// Per-generation destruction is private to `rtdb-keys`; callers destroy a disposed database's
/// generation series only through [`crate::database_keys::DatabaseKeys::destroy_series`].
///
/// ```compile_fail
/// use rtdb_keys::KeyService;
/// use rtdb_keys::names::KeyName;
///
/// async fn destroy_without_retirement(service: &dyn KeyService, generation: KeyName) {
///     service.destroy(&generation).await.unwrap();
/// }
/// ```
pub struct KeyRetirement {
    service: Arc<dyn KeyService>,
    service_id: ServiceId,
    destroy_key: Box<dyn Fn(ServiceGeneration) -> RetirementFuture<'static> + Send + Sync>,
}

impl KeyRetirement {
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
        let retirement = Self { service_id: service.service_id(), service: service.clone(), destroy_key };
        (service, retirement)
    }

    /// The [`KeyService`] handle bound to this retirement capability (decorated after [`Self::faulty`]).
    pub fn service(&self) -> &Arc<dyn KeyService> {
        &self.service
    }

    /// Wraps the compared service in [`FaultyKeyService`] while keeping the internal destroy handle
    /// on the undecorated provider (Pass L X13-p'').
    ///
    /// Takes no service and no wrapping closure: the key crate constructs the decorator itself.
    pub fn faulty(mut self, consultation: &Consultation, process: ProcessIdentity) -> Self {
        self.service = Arc::new(FaultyKeyService::new(
            Arc::clone(&self.service),
            consultation.clone(),
            process,
        ));
        self
    }

    pub(crate) fn belongs_to(&self, service: &dyn KeyService) -> bool {
        service.service_id() == self.service_id
    }

    pub(crate) async fn destroy_generation(&self, generation: ServiceGeneration) -> Result<()> {
        (self.destroy_key)(generation).await
    }
}

struct MasterKey;
impl KeySource for MasterKey {
    const DOMAIN: &'static str = "rtdb/keys/generation-master/v1";
}

pub(crate) fn wrap_with_key(master: &DataKey, key: &DataKey, context: &[u8]) -> Result<Vec<u8>> {
    let master = KeyMaterial::<MasterKey>::from_secret(master.clone());
    let binding = Binding::new("rtdb/keys/wrapped-data-key/v1").with_part(context);
    Ok(Record::seal(&master, &binding, NonceMode::Random(&SystemEffects), key.as_slice())?
        .into_bytes().to_vec())
}

pub(crate) fn unwrap_wrapped_key(
    master: &DataKey,
    wrapped: &[u8],
    context: &[u8],
) -> std::result::Result<DataKey, KeyFailure> {
    let master = KeyMaterial::<MasterKey>::from_secret(master.clone());
    let binding = Binding::new("rtdb/keys/wrapped-data-key/v1").with_part(context);
    let sealed = Sealed::from_bytes(wrapped.to_vec());
    let bytes = Record::open(&master, &binding, &sealed).map_err(KeyFailure::InvalidEnvelope)?;
    let bytes: &[u8; 32] = bytes.as_slice().try_into().map_err(|_| KeyFailure::InvalidEnvelope(
        Anomaly::from_code(crate::errors::KEY_OBJECT, "A wrapped data key must contain 32 bytes"),
    ))?;
    let mut key = DataKey::new([0; 32]);
    key.copy_from_slice(bytes);
    Ok(key)
}

/// Records under an erased generation are unreadable under the current view.
pub fn record_key_failure(failure: KeyFailure) -> Anomaly {
    match failure {
        KeyFailure::Destroyed => Anomaly::from_code(
            rtdb_blob::error::ERASED_UNDER_VIEW,
            "The view requires an erased key generation",
        ),
        failure => failure.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::LocalKeyService;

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
