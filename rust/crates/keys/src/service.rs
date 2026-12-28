use std::{future::Future, pin::Pin, sync::Arc};

use async_trait::async_trait;
use crate::names::{KeyName as ServiceGeneration, KeySeries};
#[cfg(any(test, feature = "test-support"))]
use rtdb_effects::deterministic::{Consultation, ProcessIdentity};
use rtdb_storage_encoding::coord::SpaceId;
use rtdb_value::error::{Anomaly, Result};

use bijection_effects::Entropy;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use zeroize::Zeroizing;

#[path = "service_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;

/// A key as bytes: zeroed on drop and printed as its type alone. It cannot be serialized, because no crate of this
/// workspace enables `zeroize`'s `serde` feature.
pub type DataKey = Zeroizing<[u8; 32]>;

pub fn random_key(entropy: &dyn Entropy) -> Result<DataKey> {
    let mut key = DataKey::new([0; 32]);
    entropy.fill_bytes(&mut *key).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(key)
}

/// What a key service's media guarantee about regional copies.
///
/// Durable custody and irreversible destruction are not asked of a service: the deployment settles them where it opens
/// one. A cloud deployment opens [`crate::BucketKeyService::open`], which refuses media that keep old versions, replicate,
/// lock objects or share a region. A local deployment opens [`crate::BucketKeyService::files`], which promises neither.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Qualification {
    /// The recovery-region replica holds every generation the primary holds,
    /// and destroys reach it before `destroy` returns.
    pub replica_in_step: bool,
}

impl Qualification {
    /// Nothing is guaranteed. A service reports this once its media drift.
    pub const DRIFTED: Self = Self { replica_in_step: false };
}

pub use crate::key_state::RegionalKey as GenerationState;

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
    #[allow(clippy::expect_used, reason = "An identity given twice would let one key service pass for another.")]
    pub fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, service_step::next_identity)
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

    /// Generation keys, data keys and wrapping nonces share the provider's source.
    fn entropy(&self) -> &dyn Entropy;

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

    /// [`Self::unwrap`] for a caller that leases the key, with the end of the lease of the generation that opened it, on the
    /// lease clock. The caller uses the key no longer. A service that leases nothing answers `Duration::MAX`.
    async fn unwrap_to_lease(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<(DataKey, std::time::Duration), KeyFailure>;

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState>;
}

#[async_trait]
pub(crate) trait RetirementBackend: KeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()>;
}

type RetirementFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// The non-`Clone` retirement capability separated at open for pass D's `Disposer` alone
/// (Pass L X13, X13-g'', X13-p / X13-p' / X13-p'').
///
/// Per-generation destruction is private to `rtdb-keys`; callers destroy a disposed database's
/// generation series only through [`crate::database_keys::DatabaseKeys::destroy_series`], and an expired recovery
/// bucket's generations through [`Self::destroy_recovery_generation`].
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

    /// Wraps the compared service in [`crate::faulty::FaultyKeyService`] while keeping the internal destroy handle
    /// on the undecorated provider (Pass L X13-p'').
    ///
    /// Takes no service and no wrapping closure: the key crate constructs the decorator itself.
    #[cfg(any(test, feature = "test-support"))]
    pub fn faulty(mut self, consultation: &Consultation, process: ProcessIdentity) -> Self {
        self.service = Arc::new(crate::faulty::FaultyKeyService::new(
            Arc::clone(&self.service),
            consultation.clone(),
            process,
        ));
        self
    }

    pub(crate) fn belongs_to(&self, service: &dyn KeyService) -> bool {
        service_step::same_service(service.service_id().0, self.service_id.0)
    }

    /// Destroys one generation of a recovery bucket. The owner of the bucket calls it once the bucket's fixed expiry passed;
    /// no other series is destroyed one generation at a time from outside this crate.
    pub async fn destroy_recovery_generation(&self, space: SpaceId, generation: u64) -> Result<()> {
        self.destroy_generation(ServiceGeneration { series: KeySeries::RecoveryBuckets, space, generation }).await
    }

    pub(crate) async fn destroy_generation(&self, generation: ServiceGeneration) -> Result<()> {
        (self.destroy_key)(generation).await
    }
}

struct MasterKey;
impl KeySource for MasterKey {
    const DOMAIN: &'static str = "rtdb/keys/generation-master/v1";
}

pub(crate) fn wrap_with_key(master: &DataKey, key: &DataKey, context: &[u8], entropy: &dyn Entropy) -> Result<Vec<u8>> {
    let master = KeyMaterial::<MasterKey>::from_secret(master.clone());
    let binding = Binding::new("rtdb/keys/wrapped-data-key/v1").with_part(context);
    Ok(Record::seal(&master, &binding, NonceMode::Random(entropy), key.as_slice())?
        .into_bytes().to_vec())
}

/// The key that an unwrapped record holds. Bytes of any other length are no key.
pub fn data_key(bytes: &[u8]) -> std::result::Result<DataKey, KeyFailure> {
    let mut key = DataKey::new([0; 32]);
    if !service_step::fill_key(bytes, &mut key) {
        return Err(KeyFailure::InvalidEnvelope(
            Anomaly::from_code(crate::errors::KEY_OBJECT, "A wrapped data key must contain 32 bytes"),
        ));
    }
    Ok(key)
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
    data_key(bytes.as_slice())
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
