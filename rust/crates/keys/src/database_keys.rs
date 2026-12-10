use std::sync::Arc;

use {rtdb_budget::kernel::{DatabaseId, RetirementGrant}, crate::names::KeyName};
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    Context, GenerationState, KeyRetirement, KeyService, ServicePlaintext,
    aead::{self, SystemEntropy},
    envelope::{Envelope, open_with_service, seal_with_service, sealed_service_record_size_bound},
    invalid_envelope,
    sources::{DatabaseLogKey, DatabaseReclaimKey},
};

const RECORD_HEADER: &[u8; 6] = b"RTDBR1";

/// One database's dense generation series in its domain's key service (Pass L §3.4, X13-g'').
///
/// Generation numbers are minted densely starting at 1 (`1, 2, 3, ...`) with no gaps so
/// [`Self::destroy_series`] can enumerate and destroy every generation of a disposed database by
/// point `state` reads alone, terminating at the first `GenerationState::Absent`.
#[derive(Clone)]
pub struct DatabaseKeys {
    service: Arc<dyn KeyService>,
    database: Uuid,
    domain: DatabaseId,
}

impl DatabaseKeys {
    pub fn new(service: Arc<dyn KeyService>, database: Uuid, domain: DatabaseId) -> Self {
        Self { service, database, domain }
    }

    pub fn service(&self) -> &Arc<dyn KeyService> {
        &self.service
    }

    pub fn database(&self) -> Uuid {
        self.database
    }

    pub fn domain(&self) -> DatabaseId {
        self.domain
    }

    pub fn name(&self, generation: u64) -> KeyName {
        KeyName { domain: self.domain, generation }
    }

    /// Mints generation `generation` densely: generation 1 is always first, and any `generation > 1`
    /// requires its immediate predecessor `generation - 1` not to be [`GenerationState::Absent`].
    pub async fn create(&self, generation: u64) -> Result<()> {
        if generation == 0 {
            return Err(Anomaly::from_code(
                crate::errors::GENERATION_GAP,
                "Database key generations start at 1",
            ));
        }
        if generation > 1
            && self.service.state(self.name(generation - 1)).await? == GenerationState::Absent
        {
            return Err(Anomaly::from_code(
                crate::errors::GENERATION_GAP,
                format!(
                    "Cannot create generation {generation} while predecessor {} is absent",
                    generation - 1
                ),
            ));
        }
        self.service.create(self.name(generation)).await
    }

    /// Walks the dense series `1, 2, ...` to the first absent generation and mints it.
    pub async fn create_next(&self) -> Result<u64> {
        let mut generation = 1u64;
        loop {
            match self.service.state(self.name(generation)).await? {
                GenerationState::Live | GenerationState::Destroying | GenerationState::Destroyed => {
                    generation = generation.checked_add(1).ok_or_else(|| {
                        Anomaly::from_code(
                            crate::errors::GENERATION_OVERFLOW,
                            "Database key generation counter exhausted",
                        )
                    })?;
                }
                GenerationState::Absent => {
                    self.service.create(self.name(generation)).await?;
                    return Ok(generation);
                }
            }
        }
    }

    /// Point state of `generation` in this database's series.
    pub async fn state(&self, generation: u64) -> Result<GenerationState> {
        self.service.state(self.name(generation)).await
    }

    /// Seal once and keep the returned bytes for retries of the same append or put.
    pub async fn seal(&self, generation: u64, context: Context, plaintext: &[u8]) -> Result<Vec<u8>> {
        Ok(seal_with_service(self.service.as_ref(), self.name(generation), context, plaintext)
            .await?
            .into_bytes())
    }

    /// Refuses `rtdb/unit-unreadable` (`Fault`) once the envelope's generation has been destroyed.
    pub async fn open(&self, context: Context, envelope: &[u8]) -> Result<ServicePlaintext> {
        open_with_service(self.service.as_ref(), self.domain, context, envelope)
            .await
            .map_err(|failure| match failure {
                crate::KeyFailure::Destroyed => Anomaly::from_code(
                    rtdb_blob::error::UNIT_UNREADABLE,
                    "The record's key generation has been destroyed",
                ),
                failure => failure.into(),
            })
    }

    /// Seals an outer log frame under `generation` with `rtdb-seal::Record(Random)` typed by
    /// [`DatabaseLogKey`] (Pass L §3.4).
    pub async fn seal_log_frame(
        &self,
        generation: u64,
        binding: &Binding,
        plaintext: &[u8],
    ) -> Result<Sealed<DatabaseLogKey>> {
        self.seal_typed::<DatabaseLogKey>(generation, binding, plaintext).await
    }

    /// Opens an outer log frame sealed by [`Self::seal_log_frame`].
    pub async fn open_log_frame(
        &self,
        binding: &Binding,
        sealed: &Sealed<DatabaseLogKey>,
    ) -> Result<Zeroizing<Vec<u8>>> {
        self.open_typed::<DatabaseLogKey>(binding, sealed).await
    }

    /// Seals a reclaim value under `generation` with `rtdb-seal::Record(Random)` typed by
    /// [`DatabaseReclaimKey`] (Pass L §3.4).
    pub async fn seal_reclaim(
        &self,
        generation: u64,
        binding: &Binding,
        plaintext: &[u8],
    ) -> Result<Sealed<DatabaseReclaimKey>> {
        self.seal_typed::<DatabaseReclaimKey>(generation, binding, plaintext).await
    }

    /// Opens a reclaim value sealed by [`Self::seal_reclaim`].
    pub async fn open_reclaim(
        &self,
        binding: &Binding,
        sealed: &Sealed<DatabaseReclaimKey>,
    ) -> Result<Zeroizing<Vec<u8>>> {
        self.open_typed::<DatabaseReclaimKey>(binding, sealed).await
    }

    async fn seal_typed<S: KeySource>(
        &self,
        generation: u64,
        binding: &Binding,
        plaintext: &[u8],
    ) -> Result<Sealed<S>> {
        let name = self.name(generation);
        let data_key = aead::random_key()?;
        let wrap_context = typed_wrap_context::<S>(name, binding);
        let wrapped = self.service.wrap(name, &data_key, &wrap_context).await?;
        let material = KeyMaterial::<S>::new(*data_key);
        let ciphertext = Record::seal(&material, binding, NonceMode::Random(&SystemEntropy), plaintext)?;
        let encoded = Envelope::encode(RECORD_HEADER, generation, &wrapped, ciphertext.as_bytes())?;
        Ok(Sealed::from_bytes(encoded))
    }

    async fn open_typed<S: KeySource>(
        &self,
        binding: &Binding,
        sealed: &Sealed<S>,
    ) -> Result<Zeroizing<Vec<u8>>> {
        let parsed = Envelope::parse(RECORD_HEADER, sealed.as_bytes())?;
        let name = self.name(parsed.number);
        let wrap_context = typed_wrap_context::<S>(name, binding);
        let data_key = self
            .service
            .unwrap(name, parsed.wrapped, &wrap_context)
            .await
            .map_err(|failure| match failure {
                crate::KeyFailure::Destroyed => Anomaly::from_code(
                    rtdb_blob::error::UNIT_UNREADABLE,
                    "The record's key generation has been destroyed",
                ),
                other => other.into(),
            })?;
        let material = KeyMaterial::<S>::new(*data_key);
        let inner = Sealed::<S>::from_bytes(parsed.ciphertext.to_vec());
        Record::open(&material, binding, &inner).map_err(|_| invalid_envelope())
    }

    pub fn sealed_size_bound(&self, plaintext_bytes: usize) -> Option<usize> {
        sealed_service_record_size_bound(self.service.as_ref(), plaintext_bytes)
    }

    /// Destroys this database's entire dense generation series `1, 2, ...` under `grant`
    /// (Pass L X13-g'').
    ///
    /// - Refuses unless `retirement` belongs to this `DatabaseKeys`'s key service and
    ///   `grant.condemned_series() == self.domain`.
    /// - Walks `generation = 1, 2, ...` via point `state` reads: destroys each `Live` generation
    ///   idempotently through `retirement`'s private undecorated destroy handle, skips
    ///   `Destroyed` generations, and stops at the first `Absent` generation.
    pub async fn destroy_series<G: RetirementGrant>(
        &self,
        retirement: &KeyRetirement<G>,
        grant: &G,
    ) -> Result<()> {
        if !retirement.belongs_to(self.service.as_ref()) || grant.condemned_series() != self.domain {
            return Err(Anomaly::from_code(
                crate::errors::KEY_GRANT,
                "The destruction grant condemns another database's generation series",
            ));
        }
        let mut generation = 1u64;
        loop {
            let name = self.name(generation);
            match self.service.state(name).await? {
                GenerationState::Live | GenerationState::Destroying => {
                    retirement.destroy_generation(name).await?;
                }
                GenerationState::Destroyed => {}
                GenerationState::Absent => return Ok(()),
            }
            generation = generation.checked_add(1).ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::GENERATION_OVERFLOW,
                    "Database key generation counter exhausted",
                )
            })?;
        }
    }
}

fn typed_wrap_context<S: KeySource>(name: KeyName, binding: &Binding) -> Vec<u8> {
    let mut ctx = Vec::with_capacity(S::DOMAIN.len() + 1 + 32 + 8 + binding.as_bytes().len());
    ctx.extend_from_slice(S::DOMAIN.as_bytes());
    ctx.push(0);
    ctx.extend_from_slice(&name.domain.0);
    ctx.extend_from_slice(&name.generation.to_be_bytes());
    ctx.extend_from_slice(binding.as_bytes());
    ctx
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::LocalKeyService;
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };

    struct SeriesGrant(DatabaseId);
    impl RetirementGrant for SeriesGrant {
        fn condemned_series(&self) -> DatabaseId {
            self.0
        }
    }

    #[tokio::test]
    async fn dense_minting_enforces_no_gaps_and_three_way_states() {
        let (service, _retirement) = LocalKeyService::default().with_retirement::<SeriesGrant>();
        let domain = DatabaseId([11; 32]);
        let keys = DatabaseKeys::new(service, Uuid::from_bytes([11; 16]), domain);

        assert_eq!(keys.state(1).await.unwrap(), GenerationState::Absent);
        assert_eq!(keys.create(0).await.unwrap_err().code.name, "rtdb.crypt/generation-gap");
        assert_eq!(keys.create(2).await.unwrap_err().code.name, "rtdb.crypt/generation-gap");

        assert_eq!(keys.create_next().await.unwrap(), 1);
        assert_eq!(keys.state(1).await.unwrap(), GenerationState::Live);
        assert_eq!(keys.create_next().await.unwrap(), 2);
        assert_eq!(keys.state(2).await.unwrap(), GenerationState::Live);
        assert_eq!(keys.state(3).await.unwrap(), GenerationState::Absent);
        keys.create(3).await.unwrap();
        assert_eq!(keys.state(3).await.unwrap(), GenerationState::Live);
    }

    #[tokio::test]
    async fn destroy_series_walks_dense_prefix_retries_idempotently_and_checks_grant_and_service() {
        let (service, retirement) = LocalKeyService::default().with_retirement::<SeriesGrant>();
        let domain_a = DatabaseId([21; 32]);
        let domain_b = DatabaseId([22; 32]);
        let keys_a = DatabaseKeys::new(Arc::clone(&service) as Arc<dyn KeyService>, Uuid::from_bytes([21; 16]), domain_a);
        let keys_b = DatabaseKeys::new(Arc::clone(&service) as Arc<dyn KeyService>, Uuid::from_bytes([22; 16]), domain_b);

        keys_a.create_next().await.unwrap();
        keys_a.create_next().await.unwrap();
        keys_b.create_next().await.unwrap();

        // Wrong database grant is refused.
        assert_eq!(
            keys_a.destroy_series(&retirement, &SeriesGrant(domain_b)).await.unwrap_err().code.name,
            "rtdb.store/key-grant"
        );
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Live);

        // Wrong service's retirement is refused.
        let (_, other_retirement) = LocalKeyService::default().with_retirement::<SeriesGrant>();
        assert_eq!(
            keys_a.destroy_series(&other_retirement, &SeriesGrant(domain_a)).await.unwrap_err().code.name,
            "rtdb.store/key-grant"
        );

        // Partial prefix already destroyed: retry skips Destroyed and finishes Live up to Absent.
        retirement.destroy_generation(keys_a.name(1)).await.unwrap();
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(2).await.unwrap(), GenerationState::Live);

        keys_a.destroy_series(&retirement, &SeriesGrant(domain_a)).await.unwrap();
        assert_eq!(keys_a.state(1).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(2).await.unwrap(), GenerationState::Destroyed);
        assert_eq!(keys_a.state(3).await.unwrap(), GenerationState::Absent);
        assert_eq!(keys_b.state(1).await.unwrap(), GenerationState::Live, "other database untouched");

        // Idempotent second call succeeds.
        keys_a.destroy_series(&retirement, &SeriesGrant(domain_a)).await.unwrap();
    }

    #[test]
    fn key_retirement_faulty_rebinds_service_while_keeping_destroy_undecorated() {
        let process = ProcessIdentity::new("disposer-1");
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(process.clone()),
            domain: "key-service".into(),
            operation: Some("wrap".into()),
            detail: None,
            occurrence: Occurrence::Every,
            fault: CallFault::Refuse(Anomaly::from_code(
                rtdb_value::error::Code::new("rtdb.test/key-wrap-fault", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)),
                "injected wrap failure",
            )),
        });
        let det = DeterministicEffects::new(Seed(7), plan).unwrap();
        let consultation = det.consultation();

        det.block_on(async {
            let (raw, retirement) = LocalKeyService::default().with_retirement::<SeriesGrant>();
            let retirement = retirement.faulty(&consultation, process);
            let decorated = Arc::clone(retirement.service());
            let domain = DatabaseId([31; 32]);
            let keys = DatabaseKeys::new(decorated, Uuid::from_bytes([31; 16]), domain);

            keys.create_next().await.unwrap();
            // Fault fires on the decorated service's wrap path.
            let err = keys
                .seal_log_frame(1, &Binding::new("log-frame").with_str("lsn").with_u64(1), b"payload")
                .await
                .unwrap_err();
            assert_eq!(err.code.name, "rtdb.test/key-wrap-fault");

            // `belongs_to` matches the decorated service and destroy still runs on the undecorated provider.
            keys.destroy_series(&retirement, &SeriesGrant(domain)).await.unwrap();
            assert_eq!(raw.state(keys.name(1)).await.unwrap(), GenerationState::Destroyed);
        });
        assert!(det.trace().iter().any(|entry| {
            entry.domain == "key-service"
                && entry.operation == "wrap"
                && entry.outcome == TraceOutcome::Refuse("rtdb.test/key-wrap-fault".into())
        }));
    }

    #[tokio::test]
    async fn typed_record_sealing_round_trips_and_separates_purposes() {
        let (service, retirement) = LocalKeyService::default().with_retirement::<SeriesGrant>();
        let domain = DatabaseId([41; 32]);
        let keys = DatabaseKeys::new(service, Uuid::from_bytes([41; 16]), domain);
        keys.create_next().await.unwrap();

        let binding = Binding::new("entry").with_str("seq").with_u64(7);
        let sealed_log = keys.seal_log_frame(1, &binding, b"frame-bytes").await.unwrap();
        let sealed_reclaim = keys.seal_reclaim(1, &binding, b"reclaim-bytes").await.unwrap();

        assert_eq!(keys.open_log_frame(&binding, &sealed_log).await.unwrap().as_slice(), b"frame-bytes");
        assert_eq!(keys.open_reclaim(&binding, &sealed_reclaim).await.unwrap().as_slice(), b"reclaim-bytes");

        // Cross-purpose opening fails because the key-source domain is bound into wrap context + Record AAD.
        let cross = Sealed::<DatabaseReclaimKey>::from_bytes(sealed_log.as_bytes().to_vec());
        assert!(keys.open_reclaim(&binding, &cross).await.is_err());

        // Destroyed series refuses reads with rtdb/unit-unreadable.
        keys.destroy_series(&retirement, &SeriesGrant(domain)).await.unwrap();
        assert_eq!(
            keys.open_log_frame(&binding, &sealed_log).await.unwrap_err().code.name,
            "rtdb/unit-unreadable"
        );
    }
}
