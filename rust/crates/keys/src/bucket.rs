//! P5 Key: destroyable key generations on two dedicated key buckets
//! (SPEC §2 P5, OD-SP15, O8).
//!
//! One storage domain has one multi-Region KMS key and two key buckets: a
//! primary in the serving region and a replica in the recovery region. A
//! generation's master key is stored only as KMS ciphertext under the
//! encryption context `{domain, database id, generation}`, as one object per
//! generation, in both buckets. Wrapped generations never enter the log, the
//! archive or catalog pages; those hold generation ids only.
//!
//! - `create` (P5 `generate`) returns after both buckets hold the generation.
//! - `unwrap` needs KMS and the primary bucket, and caches the master key for
//!   at most L_KEY from the start of the bucket read.
//! - `destroy` replaces the generation's object with a tombstone in both
//!   buckets and returns after both. A generation whose primary holds the
//!   tombstone and whose replica does not is `Destroying`, never `Destroyed`,
//!   so a retried series destruction reaches the recovery region too. The buckets are unversioned, with no
//!   replication, no backup plan and no Object Lock, so a replaced object
//!   leaves no readable copy (`A-destroy`). The tombstone keeps the generation
//!   destroyed: a later `create` of the same id refuses.
//! - Opening reads the posture of both media and refuses drift. Nothing reads it
//!   again once both showed none; the bucket policies deny a change to it.
//!   A recovery region that does not answer does not stop the open: the service
//!   then serves `unwrap`, because reading a key cannot weaken erasure, and
//!   `qualification()` guarantees nothing. `create` and `destroy` read the
//!   posture again first, and refuse until both media show no drift.
//!
//! Every write here is create-only or a tombstone replace; nothing else in
//! RTDB writes a key bucket.

use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};

use async_trait::async_trait;
use bijection_effects::Monotonic;
use parking_lot::Mutex;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_effects::plan::{drive, lent};
use rtdb_seal::{Binding, KeySource};
use {rtdb_value::error::{Anomaly, BusyKind, Kind, Result, Retry}, rtdb_storage_encoding::ordered_hex::hex_bytes};

use crate::{key_state::KeyState, keystore::{KeyPosture, Keystore, WrapContext}, keyrings::leases::{Held, KeyReads, LeaseUse, Leases, UNLEASED}, lease_run};

use {
    crate::{
        DataKey, random_key,
        service::{
            GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, ServiceId,
            RetirementBackend, unwrap_wrapped_key, wrap_with_key,
        },
    },
    crate::names::{DOMAIN_CONTEXT, KeyName as ServiceGeneration, KeySeries, directory::RECOVERY_KEYS},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod end_runs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod make_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod media_step;
mod memory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bucket_step;

pub use memory::{MemoryBucket, MemoryKeystore};

use end_runs::Region;
use stored_key::StoredKey;

/// Sealing domain shared by the in-memory and filesystem keystores.
pub struct DomainMaterial;
impl KeySource for DomainMaterial {
    const DOMAIN: &'static str = "rtdb/keys/local-domain-key/v1";
}

/// Bind each wrap-context pair in canonical order under the medium's label.
pub fn bind(label: &'static str, context: &WrapContext) -> Binding {
    context.iter().fold(Binding::new(label), |binding, (key, value)| {
        binding.with_str(key).with_str(value)
    })
}

/// What a provider reports about one key bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BucketPosture {
    pub region: String,
    /// Versioning was never enabled. A suspended bucket may still hold old
    /// versions, so it counts as drift. AWS Backup for S3 requires
    /// versioning, so this also rules out a backup plan.
    pub versioning_never_enabled: bool,
    pub replication: bool,
    pub object_lock: bool,
    /// The name under which an object store outside this process answers for the bucket. `None` for a directory or
    /// memory, whose settings nobody else can confirm.
    pub object_store: Option<String>,
}

impl BucketPosture {
    fn settings(&self) -> media_step::Settings {
        media_step::Settings {
            never_versioned: self.versioning_never_enabled, replicated: self.replication, locked: self.object_lock,
        }
    }
}

/// What keeps the primary bucket from forgetting a destroyed key, whatever the replica shows.
pub(crate) fn alone_drift(primary: &BucketPosture) -> Option<String> {
    media_step::drift(primary.settings(), primary.settings(), false).primary.then(|| kept_copies("primary"))
}

fn kept_copies(role: &str) -> String { format!("{role} key bucket is versioned, replicated or locked") }

fn key_drift(role: &str, key: &KeyPosture, bucket: &BucketPosture) -> Vec<String> {
    let mut drift = Vec::new();
    if !media_step::wraps(media_step::WrappingKey {
        multi_region: key.multi_region, enabled: key.enabled, symmetric: key.symmetric,
    }) {
        drift.push(format!("{role} domain key is not an enabled symmetric multi-Region key"));
    }
    if key.region != bucket.region {
        drift.push(format!("{role} domain key and bucket are in different regions"));
    }
    drift
}

fn settled(drift: Vec<String>) -> std::result::Result<(), Unfit> {
    if drift.is_empty() { return Ok(()); }
    Err(Unfit::Refused(Anomaly::from_code(crate::errors::KEY_MEDIA_DRIFT, drift.join("; "))))
}

/// What keeps two buckets from forgetting a destroyed key in two regions. Empty when nothing does.
pub(crate) fn pair_drift(primary: &BucketPosture, replica: &BucketPosture) -> Vec<String> {
    let found = media_step::drift(primary.settings(), replica.settings(), primary.region == replica.region);
    let mut drift = Vec::new();
    for (role, drifted) in [("primary", found.primary), ("replica", found.replica)] {
        if drifted {
            drift.push(kept_copies(role));
        }
    }
    if found.one_region {
        drift.push("the replica key bucket is in the primary region".to_owned());
    }
    drift
}

/// One key bucket. Object bytes never leave the bucket except through `get`.
#[async_trait]
pub trait KeyBucket: Send + Sync {
    async fn posture(&self) -> Result<BucketPosture>;
    async fn get(&self, name: &str) -> Result<Option<Vec<u8>>>;
    /// Create-only. `false` if the name is already bound; its bytes are unchanged.
    async fn create(&self, name: &str, bytes: &[u8]) -> Result<bool>;
    /// Replaces whatever the name holds. In an unversioned bucket the previous bytes leave no readable copy. A provider may
    /// refuse a replace that meets another writer, and the caller then repeats it.
    async fn replace(&self, name: &str, bytes: &[u8]) -> Result<()>;
}

/// A bucket and the keystore that wraps its generations, in the same region.
#[derive(Clone)]
pub struct Medium {
    pub bucket: Arc<dyn KeyBucket>,
    pub keystore: Arc<dyn Keystore>,
}

/// How long the settings of the recovery region are waited for. It is then out of reach, as after a refusal that a retry may end.
const RECOVERY_LIMIT: Duration = Duration::from_secs(5);

/// Why the settings of the media do not admit a change of a key.
pub(crate) enum Unfit {
    /// The recovery region did not answer, which says nothing of its settings.
    Unanswered(Anomaly),
    /// A drift, or a refusal that a retry does not end.
    Refused(Anomaly),
}

impl From<Unfit> for Anomaly {
    fn from(unfit: Unfit) -> Self {
        match unfit {
            Unfit::Unanswered(error) | Unfit::Refused(error) => error,
        }
    }
}

/// `read` of the recovery region's settings, for at most [`RECOVERY_LIMIT`].
pub(crate) async fn of_recovery<T>(clock: &dyn Monotonic, read: impl Future<Output = Result<T>>) -> std::result::Result<T, Unfit> {
    tokio::select! {
        biased;
        read = read => read.map_err(|error| match error.retry() {
            Retry::Never => Unfit::Refused(error),
            Retry::Now | Retry::Later | Retry::ResolveFirst => Unfit::Unanswered(error),
        }),
        () = clock.sleep(RECOVERY_LIMIT) => Err(Unfit::Unanswered(Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(), "The recovery region does not answer for its key bucket",
        ))),
    }
}

/// `KeyService` for one storage domain on a primary and a replica key bucket.
pub struct BucketKeyService {
    entropy: Arc<dyn bijection_effects::Entropy>,
    monotonic: Arc<dyn Monotonic>,
    service_id: ServiceId,
    domain: StorageDomain,
    primary: Medium,
    replica: Medium,
    /// What these media can guarantee while they show no drift.
    ceiling: Qualification,
    /// Both media were not yet read without drift.
    drifted: Mutex<bool>,
    masters: Leases<ServiceGeneration, DataKey>,
}

impl BucketKeyService {
    /// Separates the retirement capability for pass D's `Disposer` (Pass L X13).
    pub fn with_retirement(self) -> (Arc<Self>, KeyRetirement) {
        KeyRetirement::for_service(self)
    }

    /// Reads both media and refuses to open on drift. A replica out of reach opens a service that creates and destroys
    /// nothing until it answers. In the recovery region the caller passes the recovery bucket as `primary`.
    pub async fn open(domain: StorageDomain, primary: Medium, replica: Medium, effects: &rtdb_effects::Effects) -> Result<Self> {
        Self::open_with_ceiling(
            domain,
            primary,
            replica,
            Qualification { replica_in_step: true },
            effects,
        )
        .await
    }

    /// Two media on a single host can never attest independent regional custody.
    pub async fn open_local(domain: StorageDomain, primary: Medium, replica: Medium, effects: &rtdb_effects::Effects) -> Result<Self> {
        Self::open_with_ceiling(domain, primary, replica, Qualification::DRIFTED, effects).await
    }

    async fn open_with_ceiling(
        domain: StorageDomain,
        primary: Medium,
        replica: Medium,
        ceiling: Qualification,
        effects: &rtdb_effects::Effects,
    ) -> Result<Self> {
        let service = Self {
            service_id: ServiceId::new(),
            entropy: effects.entropy().clone(),
            monotonic: effects.monotonic().clone(),
            domain,
            primary,
            replica,
            ceiling,
            drifted: Mutex::new(true),
            masters: Leases::new(crate::keyrings::key_lease_time(&crate::keyrings::key_runtime(effects)), effects.monotonic().clone()),
        };
        match service.requalify().await {
            Ok(()) | Err(Unfit::Unanswered(_)) => Ok(service),
            Err(Unfit::Refused(error)) => Err(error),
        }
    }

    pub fn domain(&self) -> &StorageDomain {
        &self.domain
    }

    /// Reads both media, and holds what they show until the next read.
    async fn requalify(&self) -> std::result::Result<(), Unfit> {
        let checked = self.check().await;
        *self.drifted.lock() = checked.is_err();
        checked
    }

    /// A service that opened while the recovery region was out of reach reads the media again before it changes a key.
    async fn admit_change(&self) -> Result<()> {
        if *self.drifted.lock() { self.requalify().await?; }
        Ok(())
    }

    /// The primary is judged first and alone, so an outage of the recovery region hides no drift of it.
    async fn check(&self) -> std::result::Result<(), Unfit> {
        let serving = async { Ok::<_, Anomaly>((self.primary.bucket.posture().await?, self.primary.keystore.posture().await?)) };
        let (primary, primary_key) = serving.await.map_err(Unfit::Refused)?;
        settled(alone_drift(&primary).into_iter().chain(key_drift("primary", &primary_key, &primary)).collect())?;
        let (replica, replica_key) = of_recovery(self.monotonic.as_ref(), async {
            Ok::<_, Anomaly>((self.replica.bucket.posture().await?, self.replica.keystore.posture().await?))
        }).await?;
        let mut drift = pair_drift(&primary, &replica);
        drift.extend(key_drift("replica", &replica_key, &replica));
        if primary_key.key_id != replica_key.key_id {
            drift.push("the two domain keys are not replicas of one multi-Region key".to_owned());
        }
        settled(drift)
    }

    fn medium(&self, region: Region) -> &Medium {
        match region {
            Region::Serving => &self.primary,
            Region::Recovery => &self.replica,
        }
    }

    fn object(&self, generation: ServiceGeneration) -> String {
        object_name(&self.domain, generation)
    }

    fn context(&self, generation: ServiceGeneration) -> WrapContext {
        wrap_context(&self.domain, generation)
    }

    async fn master(
        &self,
        generation: ServiceGeneration,
    ) -> std::result::Result<DataKey, KeyFailure> {
        Ok(unwrap_master(&self.masters, &self.primary, &self.domain, generation, LeaseUse::Now).await?.0)
    }

    /// A key derived from `generation`'s master for one `purpose` and exact `binding`, never the master itself.
    /// It reads this service's primary bucket, so a destroyed generation derives nothing, and the derivation leaves
    /// no copy beyond the master's own lease. A recovery region whose serving region is lost opens
    /// [`RegionalGenerations`] instead.
    pub async fn derived_key(
        &self, generation: ServiceGeneration, purpose: &'static [u8], binding: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        derive(&self.master(generation).await?, purpose, binding)
    }
}

fn object_name(domain: &StorageDomain, generation: ServiceGeneration) -> String {
    let generation_path = format!("{}/{:020}", hex_bytes(&generation.space.0), generation.generation);
    match generation.series {
        KeySeries::Tokens => format!("keys/{domain}/{generation_path}"),
        KeySeries::RecoveryBuckets => format!("keys/{domain}/{RECOVERY_KEYS}/{generation_path}"),
    }
}

fn wrap_context(domain: &StorageDomain, generation: ServiceGeneration) -> WrapContext {
    BTreeMap::from([
        (DOMAIN_CONTEXT, domain.to_string()),
        ("database_id", hex_bytes(&generation.space.0)),
        ("generation", generation.generation.to_string()),
    ])
}

async fn read_stored(bucket: &dyn KeyBucket, name: &str) -> std::result::Result<Held<Vec<u8>>, KeyFailure> {
    let Some(bytes) = bucket.get(name).await.map_err(KeyFailure::Unavailable)? else { return Ok(Held::Absent) };
    match stored_key::read(&bytes) {
        StoredKey::Live(wrapped) => Ok(Held::Live(wrapped.to_vec())),
        StoredKey::Tombstone => Ok(Held::Destroyed),
        StoredKey::Foreign => Err(KeyFailure::InvalidEnvelope(Anomaly::from_code(
            crate::errors::KEY_OBJECT,
            "A key bucket object is neither a generation nor a tombstone",
        ))),
    }
}

/// The master of `generation` as `medium` holds it.
struct MasterReads<'a> {
    medium: &'a Medium,
    domain: &'a StorageDomain,
    generation: ServiceGeneration,
}

impl KeyReads for MasterReads<'_> {
    type Wrapped = Vec<u8>;
    type Key = DataKey;
    type Error = KeyFailure;

    async fn read(&self) -> std::result::Result<Held<Vec<u8>>, KeyFailure> {
        read_stored(self.medium.bucket.as_ref(), &object_name(self.domain, self.generation)).await
    }

    async fn open(&self, wrapped: Vec<u8>) -> std::result::Result<(DataKey, Duration), KeyFailure> {
        let master = self.medium.keystore.unwrap(&wrapped, &wrap_context(self.domain, self.generation)).await?;
        Ok((master, UNLEASED))
    }
}

fn media_drifted() -> Anomaly {
    Anomaly::from_code(
        crate::errors::KEY_MEDIA_DRIFT,
        "The key buckets or domain key drifted; creation and destruction are refused",
    )
}

fn unordered() -> Anomaly {
    Anomaly::from_code(crate::errors::KEY_OBJECT, "A step on a key generation got the answer of another step")
}

/// `generation`'s master as `medium` holds it, unwrapped under `medium`'s domain key and leased for at most
/// [`logkeeper_primitives::L_KEY`] from the start of the bucket read, with the end of that lease.
async fn unwrap_master(
    masters: &Leases<ServiceGeneration, DataKey>, medium: &Medium, domain: &StorageDomain, generation: ServiceGeneration,
    purpose: LeaseUse,
) -> std::result::Result<(DataKey, Duration), KeyFailure> {
    let slot = masters.slot(generation);
    let _guard = slot.lock().await;
    slot.serve(&MasterReads { medium, domain, generation }, purpose).await.map_err(|refusal| match refusal {
        lease_run::Refusal::Failed(failure) => failure,
        lease_run::Refusal::Destroyed => KeyFailure::Destroyed,
        lease_run::Refusal::Absent => KeyFailure::Unknown,
        lease_run::Refusal::Late => KeyFailure::Unavailable(Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(),
            "The provider did not unwrap the generation within its serving lease",
        )),
        lease_run::Refusal::Stray => KeyFailure::Unavailable(unordered()),
    })
}

/// The calls of [`make_run`] for one generation, and the bytes that the serving region holds for it.
struct MakePort<'a> {
    service: &'a BucketKeyService,
    generation: ServiceGeneration,
    name: String,
    kept: Vec<u8>,
}

impl MakePort<'_> {
    async fn answer(&mut self, ask: make_run::Ask) -> Result<make_run::Told<Anomaly>> {
        use make_run::{Told, What};

        let service = self.service;
        Ok(match ask.what {
            What::Look => {
                let held = read_stored(service.primary.bucket.as_ref(), &self.name).await?;
                let state = held.state();
                if let Held::Live(wrapped) = held { self.kept = stored_key::live(&wrapped); }
                Told::Slot(state)
            }
            What::Offer => {
                let master = random_key(service.entropy())?;
                let wrapped = service.primary.keystore.wrap(&master, &service.context(self.generation)).await?;
                self.kept = stored_key::live(&wrapped);
                Told::Bound(service.primary.bucket.create(&self.name, &self.kept).await?)
            }
            What::Copy => Told::Bound(service.replica.bucket.create(&self.name, &self.kept).await?),
            What::LookCopy => {
                let held = service.replica.bucket.get(&self.name).await?;
                // The bytes decide, so an object that does not decode differs like any other.
                let slot = match held.as_deref().map(stored_key::read) {
                    None => KeyState::Absent,
                    Some(StoredKey::Tombstone) => KeyState::Destroyed,
                    Some(StoredKey::Live(_) | StoredKey::Foreign) => KeyState::Live,
                };
                Told::Copied { slot, same: held.as_ref() == Some(&self.kept) }
            }
        })
    }
}

fn derive(master: &DataKey, purpose: &'static [u8], binding: &[u8]) -> std::result::Result<DataKey, KeyFailure> {
    rtdb_crypto::symmetric::hkdf_sha256::<32>(purpose, master.as_slice(), &[binding]).map_err(|_| {
        KeyFailure::InvalidEnvelope(Anomaly::from_code(crate::errors::KEY_OBJECT, "A generation key does not derive"))
    })
}

/// One region's medium of a storage domain's generations, read only: the recovery region's key bucket under the
/// domain key's regional replica, opened alone once the serving region is lost, when [`BucketKeyService::open`]
/// cannot reach both media.
///
/// - It creates, mirrors and destroys nothing and checks no posture: reading a key cannot weaken erasure.
/// - A generation its bucket holds as a tombstone derives nothing, so a regional destruction erases this region's
///   copy for every reader here.
/// - It hands out only keys derived for one purpose and binding, never a master.
pub struct RegionalGenerations {
    domain: StorageDomain,
    medium: Medium,
    masters: Leases<ServiceGeneration, DataKey>,
}

impl RegionalGenerations {
    pub fn open(domain: StorageDomain, medium: Medium, effects: &rtdb_effects::Effects) -> Self {
        Self { domain, medium, masters: Leases::new(crate::keyrings::key_lease_time(&crate::keyrings::key_runtime(effects)), effects.monotonic().clone()) }
    }

    pub fn domain(&self) -> &StorageDomain {
        &self.domain
    }

    /// [`BucketKeyService::derived_key`] from this region's medium alone.
    pub async fn derived_key(
        &self, generation: ServiceGeneration, purpose: &'static [u8], binding: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        derive(&unwrap_master(&self.masters, &self.medium, &self.domain, generation, LeaseUse::Now).await?.0, purpose, binding)
    }
}

#[async_trait]
impl KeyService for BucketKeyService {
    fn entropy(&self) -> &dyn bijection_effects::Entropy { self.entropy.as_ref() }

    fn service_id(&self) -> ServiceId {
        self.service_id
    }

    fn qualification(&self) -> Qualification {
        if bucket_step::is_in_step(*self.drifted.lock(), self.ceiling.replica_in_step) {
            self.ceiling
        } else {
            Qualification::DRIFTED
        }
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        self.admit_change().await?;
        let port = MakePort { service: self, generation, name: self.object(generation), kept: Vec::new() };
        let drifted = *self.drifted.lock();
        let Ok((end, _)) = drive(lent(make_run::begin(drifted), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(make_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map(drop).map_err(|refusal| match refusal {
            make_run::Refusal::Failed(error) => error,
            make_run::Refusal::Drifted => media_drifted(),
            make_run::Refusal::Destroyed => KeyFailure::Destroyed.into(),
            make_run::Refusal::Diverged => Anomaly::from_code(
                crate::errors::KEY_REPLICA_DIVERGED,
                "The replica key bucket holds a different generation under this name",
            ),
            make_run::Refusal::Unbound => Anomaly::from_code(
                Kind::Busy(BusyKind::Busy).code(),
                "The key bucket refuses a new generation and shows none under its name",
            ),
            make_run::Refusal::Stray => unordered(),
        })
    }

    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>> {
        let master = self.master(generation).await.map_err(Anomaly::from)?;
        wrap_with_key(&master, key, context, self.entropy())
    }

    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        let master = self.master(generation).await?;
        unwrap_wrapped_key(&master, wrapped, context)
    }

    async fn unwrap_to_lease(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<(DataKey, Duration), KeyFailure> {
        let (master, until) = unwrap_master(&self.masters, &self.primary, &self.domain, generation, LeaseUse::Opening).await?;
        Ok((unwrap_wrapped_key(&master, wrapped, context)?, until))
    }

    /// A generation the primary holds destroyed is destroyed only once the replica holds it destroyed too: a
    /// `destroy` that failed after the primary took its tombstone leaves the replica's copy readable, and
    /// `destroy_series` destroys a [`GenerationState::Destroying`] generation again.
    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        let name = &self.object(generation);
        let Ok(end) = drive(end_runs::state(), |look: end_runs::Look| async move {
            let read = read_stored(self.medium(look.region).bucket.as_ref(), name).await;
            Ok::<_, Infallible>(match read {
                Ok(held) => end_runs::Seen::Slot(held.state()),
                Err(failure) => end_runs::Seen::Failed(Anomaly::from(failure)),
            })
        }).await;
        end
    }
}

#[async_trait]
impl RetirementBackend for BucketKeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()> {
        self.admit_change().await?;
        let slot = self.masters.slot(generation);
        let _guard = slot.lock().await;
        slot.clear();
        let name = &self.object(generation);
        let drifted = *self.drifted.lock();
        let Ok(end) = drive(end_runs::destroy(drifted), |bury: end_runs::Bury| async move {
            let replaced = self.medium(bury.region).bucket.replace(name, stored_key::tombstone()).await;
            Ok::<_, Infallible>(match replaced {
                Ok(()) => end_runs::Buried::Done,
                Err(error) => end_runs::Buried::Failed(error),
            })
        }).await;
        end.map_err(|refusal| match refusal {
            end_runs::EndRefusal::Failed(error) => error,
            end_runs::EndRefusal::Drifted => media_drifted(),
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use logkeeper_primitives::L_KEY;
    use rtdb_storage_encoding::coord::SpaceId;
    use rtdb_value::error::UnavailableKind;

    use super::{memory::ReplaceFault, *};
    use crate::service::RetirementBackend;

    #[tokio::test]
    async fn generation_creation_refuses_before_writing_when_the_provider_cannot_draw() {
        use bijection_effects::{Entropy, EntropyFailed};
        struct Refuse;
        impl Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), EntropyFailed> { Err(EntropyFailed) }
        }

        let host = rtdb_effects::system::effects();
        let effects = rtdb_effects::Effects::new(host.monotonic().clone(), host.wall().clone(), Arc::new(Refuse), None);
        let (primary, replica) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", host.entropy().clone()).unwrap();
        let service = BucketKeyService::open(
            StorageDomain::new("d").unwrap(),
            Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), keystore: Arc::new(primary) },
            Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), keystore: Arc::new(replica) },
            &effects,
        ).await.unwrap();
        let generation = ServiceGeneration::token(SpaceId([1; 32]), 1);
        assert!(service.create(generation).await.is_err());
        assert_eq!(service.state(generation).await.unwrap(), GenerationState::Absent);
    }

    /// The grants of the key buckets name these paths (`rust/crates/iam/src/key_home.rs`).
    #[test]
    fn the_keys_of_recovery_buckets_have_a_path_of_their_own() {
        let domain = StorageDomain::new("d").unwrap();
        let token = ServiceGeneration::token(SpaceId([1; 32]), 7);
        let space = "01".repeat(32);
        assert_eq!(object_name(&domain, token), format!("keys/d/{space}/00000000000000000007"));
        let recovery = ServiceGeneration { series: KeySeries::RecoveryBuckets, ..token };
        assert_eq!(object_name(&domain, recovery), format!("keys/d/recovery/{space}/00000000000000000007"));
    }

    #[tokio::test]
    async fn opening_refuses_media_that_could_keep_a_destroyed_key_or_lose_a_live_one() {
        let (serving, recovery) = ("eu-north-1", "eu-west-1");
        let clean = BucketPosture {
            region: recovery.into(), versioning_never_enabled: true, replication: false, object_lock: false,
            object_store: None,
        };
        let key = KeyPosture {
            key_id: "k".into(), region: recovery.into(), multi_region: true, enabled: true, symmetric: true,
        };
        let cases = [
            (clean.clone(), key.clone(), true),
            (BucketPosture { versioning_never_enabled: false, ..clean.clone() }, key.clone(), false),
            (BucketPosture { replication: true, ..clean.clone() }, key.clone(), false),
            (BucketPosture { object_lock: true, ..clean.clone() }, key.clone(), false),
            (BucketPosture { region: serving.into(), ..clean.clone() }, KeyPosture { region: serving.into(), ..key.clone() }, false),
            (clean.clone(), KeyPosture { multi_region: false, ..key.clone() }, false),
            (clean.clone(), KeyPosture { enabled: false, ..key.clone() }, false),
            (clean, KeyPosture { key_id: "another".into(), ..key }, false),
        ];
        for (bucket_posture, key_posture, admitted) in cases {
            let (primary, replica) = MemoryKeystore::pair("k", serving, recovery, rtdb_effects::system::entropy()).unwrap();
            let bucket = MemoryBucket::new(recovery);
            bucket.set_posture(bucket_posture.clone());
            replica.set_posture(key_posture.clone());
            let opened = BucketKeyService::open(
                StorageDomain::new("d").unwrap(),
                Medium { bucket: Arc::new(MemoryBucket::new(serving)), keystore: Arc::new(primary) },
                Medium { bucket: Arc::new(bucket), keystore: Arc::new(replica) },
                &rtdb_effects::system::effects(),
            ).await;
            match opened {
                Ok(service) => assert!(admitted && service.qualification().replica_in_step, "{bucket_posture:?} {key_posture:?}"),
                Err(error) => assert!(!admitted && error.code == crate::errors::KEY_MEDIA_DRIFT, "{bucket_posture:?} {key_posture:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_silent_recovery_region_does_not_stop_the_open_and_no_key_changes_until_it_answers() {
        let effects = rtdb_effects::system::effects();
        let (primary_key, replica_key) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", effects.entropy().clone()).unwrap();
        let (primary, replica) = (Arc::new(MemoryBucket::new("eu-north-1")), Arc::new(MemoryBucket::new("eu-west-1")));
        let (primary_key, replica_key) = (Arc::new(primary_key), Arc::new(replica_key));
        let open = || BucketKeyService::open(
            StorageDomain::new("d").unwrap(),
            Medium { bucket: primary.clone(), keystore: primary_key.clone() },
            Medium { bucket: replica.clone(), keystore: replica_key.clone() },
            &effects,
        );
        open().await.unwrap().create(GENERATION).await.unwrap();

        replica.lose_posture(true);
        let service = open().await.unwrap();
        assert_eq!(service.qualification(), Qualification::DRIFTED);
        service.derived_key(GENERATION, b"purpose", b"binding").await.unwrap();
        let next = ServiceGeneration { generation: 2, ..GENERATION };
        assert_ne!(service.create(next).await.unwrap_err().retry(), Retry::Never);
        assert_ne!(service.destroy_key(GENERATION).await.unwrap_err().retry(), Retry::Never);
        assert_eq!(service.state(next).await.unwrap(), GenerationState::Absent);
        assert_eq!(service.state(GENERATION).await.unwrap(), GenerationState::Live, "no tombstone stands in one region alone");

        replica.lose_posture(false);
        service.create(next).await.unwrap();
        service.destroy_key(GENERATION).await.unwrap();
        assert_eq!(service.state(GENERATION).await.unwrap(), GenerationState::Destroyed);
        assert!(service.qualification().replica_in_step);
    }

    #[tokio::test]
    async fn a_drifted_primary_is_refused_while_the_recovery_region_is_out_of_reach() {
        let (primary_key, replica_key) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let (primary, replica) = (Arc::new(MemoryBucket::new("eu-north-1")), Arc::new(MemoryBucket::new("eu-west-1")));
        let posture = primary.posture().await.unwrap();
        primary.set_posture(BucketPosture { versioning_never_enabled: false, ..posture });
        replica.lose_posture(true);
        let refused = BucketKeyService::open(
            StorageDomain::new("d").unwrap(),
            Medium { bucket: primary, keystore: Arc::new(primary_key) }, Medium { bucket: replica, keystore: Arc::new(replica_key) },
            &rtdb_effects::system::effects(),
        ).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::KEY_MEDIA_DRIFT);
    }

    #[tokio::test]
    async fn a_regional_reader_derives_from_its_region_alone_and_nothing_once_destroyed() {
        let (primary_key, replica_key) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let replica = Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), keystore: Arc::new(replica_key) };
        let domain = StorageDomain::new("d").unwrap();
        let service = BucketKeyService::open(
            domain.clone(), Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), keystore: Arc::new(primary_key) },
            replica.clone(),
            &rtdb_effects::system::effects(),
        ).await.unwrap();
        let generation = ServiceGeneration::token(SpaceId([1; 32]), 1);
        service.create(generation).await.unwrap();
        let served = service.derived_key(generation, b"purpose", b"binding").await.unwrap();

        // The reader holds the recovery region's medium alone, yet derives the serving region's key.
        let regional = RegionalGenerations::open(domain.clone(), replica.clone(), &rtdb_effects::system::effects());
        assert_eq!(regional.domain(), &domain);
        assert_eq!(*regional.derived_key(generation, b"purpose", b"binding").await.unwrap(), *served);
        assert_ne!(*regional.derived_key(generation, b"purpose", b"other").await.unwrap(), *served);
        let absent = ServiceGeneration::token(SpaceId([1; 32]), 2);
        assert!(matches!(regional.derived_key(absent, b"purpose", b"binding").await, Err(KeyFailure::Unknown)));

        service.destroy_key(generation).await.unwrap();
        let fresh = RegionalGenerations::open(domain, replica, &rtdb_effects::system::effects());
        assert!(matches!(fresh.derived_key(generation, b"purpose", b"binding").await, Err(KeyFailure::Destroyed)),
            "a regional destruction erases this region's copy for every reader here");
    }

    struct Media {
        service: BucketKeyService,
        primary: Arc<MemoryBucket>,
        replica: Arc<MemoryBucket>,
        primary_key: Arc<MemoryKeystore>,
    }

    impl Media {
        async fn open() -> Self {
            let (primary_key, replica_key) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
            let (primary, replica) = (Arc::new(MemoryBucket::new("eu-north-1")), Arc::new(MemoryBucket::new("eu-west-1")));
            let primary_key = Arc::new(primary_key);
            let service = BucketKeyService::open(
                StorageDomain::new("d").unwrap(),
                Medium { bucket: primary.clone(), keystore: primary_key.clone() },
                Medium { bucket: replica.clone(), keystore: Arc::new(replica_key) },
                &rtdb_effects::system::effects(),
            ).await.unwrap();
            Self { service, primary, replica, primary_key }
        }

        async fn assert_destroyed(&self, generation: ServiceGeneration) {
            assert_eq!(self.service.state(generation).await.unwrap(), GenerationState::Destroyed);
            for bucket in [&self.primary, &self.replica] {
                assert_eq!(bucket.get(&self.service.object(generation)).await.unwrap().as_deref(), Some(stored_key::tombstone()));
            }
        }
    }

    const GENERATION: ServiceGeneration = ServiceGeneration::token(SpaceId([1; 32]), 1);

    #[tokio::test]
    async fn a_contended_destroy_is_refused_and_a_repeat_finishes_it_in_both_regions() {
        let media = Media::open().await;
        media.service.create(GENERATION).await.unwrap();
        for (bucket, left) in [(&media.primary, GenerationState::Live), (&media.replica, GenerationState::Destroying)] {
            bucket.fail_next_replace(ReplaceFault::Contended);
            let refused = media.service.destroy_key(GENERATION).await.unwrap_err();
            assert!(refused.code == Kind::Busy(BusyKind::Busy).code(), "{refused:?}");
            assert_eq!(media.service.state(GENERATION).await.unwrap(), left);
        }
        media.service.destroy_key(GENERATION).await.unwrap();
        media.assert_destroyed(GENERATION).await;
    }

    #[tokio::test]
    async fn a_destroy_whose_reply_is_lost_is_not_reported_as_done_and_a_repeat_finishes_it() {
        let media = Media::open().await;
        media.service.create(GENERATION).await.unwrap();
        // The replica's tombstone stands although its reply was lost, so the state is what the buckets hold.
        for (bucket, left) in [(&media.primary, GenerationState::Destroying), (&media.replica, GenerationState::Destroyed)] {
            bucket.fail_next_replace(ReplaceFault::ReplyLost);
            let unknown = media.service.destroy_key(GENERATION).await.unwrap_err();
            assert!(unknown.code == public::OUTCOME_UNKNOWN.code(), "{unknown:?}");
            assert_eq!(media.service.state(GENERATION).await.unwrap(), left);
        }
        media.service.destroy_key(GENERATION).await.unwrap();
        media.assert_destroyed(GENERATION).await;
    }

    #[tokio::test]
    async fn a_disabled_domain_key_neither_makes_nor_opens_a_generation() {
        let media = Media::open().await;
        media.service.create(GENERATION).await.unwrap();
        let enabled = media.primary_key.posture().await.unwrap();
        media.primary_key.set_posture(KeyPosture { enabled: false, ..enabled.clone() });
        let next = ServiceGeneration { generation: 2, ..GENERATION };
        assert!(media.service.create(next).await.is_err());
        assert_eq!(media.service.state(next).await.unwrap(), GenerationState::Absent);
        let reader = RegionalGenerations::open(
            StorageDomain::new("d").unwrap(), Medium { bucket: media.primary.clone(), keystore: media.primary_key.clone() },
            &rtdb_effects::system::effects(),
        );
        assert!(matches!(reader.derived_key(GENERATION, b"purpose", b"binding").await, Err(KeyFailure::Unavailable(_))));

        media.primary_key.set_posture(enabled);
        reader.derived_key(GENERATION, b"purpose", b"binding").await.unwrap();
        media.service.create(next).await.unwrap();
    }

    #[tokio::test]
    async fn destruction_on_another_service_takes_effect_when_the_master_lease_ends() {
        let domain = StorageDomain::new("d").unwrap();
        let (primary_key, replica_key) = MemoryKeystore::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let primary = Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), keystore: Arc::new(primary_key) };
        let replica = Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), keystore: Arc::new(replica_key) };
        let writer = BucketKeyService::open(domain.clone(), primary.clone(), replica.clone(), &rtdb_effects::system::effects()).await.unwrap();
        let mut reader = BucketKeyService::open(domain, replica, primary, &rtdb_effects::system::effects()).await.unwrap();
        let clock = Arc::new(crate::memory::ManualLeaseClock::default());
        reader.masters = Leases::new(clock.clone(), rtdb_effects::system::monotonic());
        let generation = ServiceGeneration::token(SpaceId([1; 32]), 1);
        let key = DataKey::new([42; 32]);
        let context = b"series";
        writer.create(generation).await.unwrap();
        let wrapped = writer.wrap(generation, &key, context).await.unwrap();
        assert_eq!(reader.unwrap(generation, &wrapped, context).await.unwrap().as_slice(), key.as_slice());

        assert_eq!(reader.unwrap_to_lease(generation, &wrapped, context).await.unwrap().1, L_KEY);

        writer.destroy_key(generation).await.unwrap();
        let tick = std::time::Duration::from_nanos(1);
        clock.advance(L_KEY - tick);
        assert_eq!(reader.unwrap(generation, &wrapped, context).await.unwrap().as_slice(), key.as_slice());

        clock.advance(tick);
        assert!(matches!(reader.unwrap(generation, &wrapped, context).await, Err(KeyFailure::Destroyed)));
    }

}
