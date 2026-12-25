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
//!   again while the service runs; the bucket policies deny a change to it.
//!   `qualification()` reports what that read found.
//!   `create` and `destroy` refuse while it shows drift; `unwrap` keeps
//!   serving, because reading a key cannot weaken erasure.
//!
//! Every write here is create-only or a tombstone replace; nothing else in
//! RTDB writes a key bucket.

use std::{collections::BTreeMap, fmt, sync::Arc};

use async_trait::async_trait;
use keyhome::L_KEY;
use parking_lot::Mutex;
use rtdb_seal::{Binding, KeySource};
use rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, ordered_hex::hex_bytes};
use zeroize::Zeroizing;

use crate::{key_state::{self, CreateKey, KeyState, MirrorKey, RegionalKey}, keyrings::leases::Leases};

use {
    crate::{
        DataKey, random_key,
        service::{
            GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, ServiceId,
            RetirementBackend, unwrap_wrapped_key, wrap_with_key,
        },
    },
    crate::names::{KeyName as ServiceGeneration, KeySeries},
};

mod file;
mod memory;

pub use file::{FileBucket, FileDomainKey};
pub use memory::{MemoryBucket, MemoryDomainKey};

const LIVE: &[u8] = b"rtdb/key/v1\0";
const TOMBSTONE: &[u8] = b"rtdb/key-destroyed/v1\0";

/// The unit of object and key isolation. One KMS key, one pair of key buckets
/// and the pool task roles' grants are scoped to it.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StorageDomain(String);

impl StorageDomain {
    /// 1 to 63 bytes of `[a-z0-9-]`, so the name is safe in object keys,
    /// encryption contexts and IAM conditions.
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        let valid = !name.is_empty()
            && name.len() <= 63
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
        if valid {
            Ok(Self(name))
        } else {
            Err(Anomaly::from_code(
                crate::errors::STORAGE_DOMAIN,
                "A storage domain name is 1 to 63 bytes of lowercase letters, digits and '-'",
            ))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StorageDomain {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

struct DomainMaterial;
impl KeySource for DomainMaterial {
    const DOMAIN: &'static str = "rtdb/keys/local-domain-key/v1";
}

fn bind(label: &'static str, context: &EncryptionContext) -> Binding {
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
    fn clean(&self) -> bool {
        self.versioning_never_enabled && !self.replication && !self.object_lock
    }
}

/// What keeps two buckets from forgetting a destroyed key in two regions. Empty when nothing does.
pub(crate) fn pair_drift(primary: &BucketPosture, replica: &BucketPosture) -> Vec<String> {
    let mut drift = Vec::new();
    for (role, posture) in [("primary", primary), ("replica", replica)] {
        if !posture.clean() {
            drift.push(format!(
                "{role} key bucket is versioned, replicated or locked"
            ));
        }
    }
    if primary.region == replica.region {
        drift.push("the replica key bucket is in the primary region".to_owned());
    }
    drift
}

/// What a provider reports about one domain key in one region.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyPosture {
    /// Multi-Region keys share this id in every region.
    pub key_id: String,
    pub region: String,
    pub multi_region: bool,
    pub enabled: bool,
    /// A symmetric `ENCRYPT_DECRYPT` key.
    pub symmetric: bool,
}

/// KMS encryption context, bound to every stored generation.
pub type EncryptionContext = BTreeMap<&'static str, String>;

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

/// A storage domain's KMS key in one region.
#[async_trait]
pub trait DomainKey: Send + Sync {
    async fn posture(&self) -> Result<KeyPosture>;
    async fn encrypt(&self, plaintext: &[u8], context: &EncryptionContext) -> Result<Vec<u8>>;
    async fn decrypt(
        &self,
        ciphertext: &[u8],
        context: &EncryptionContext,
    ) -> Result<Zeroizing<Vec<u8>>>;
}

/// A bucket and the domain key's replica in the same region.
#[derive(Clone)]
pub struct Medium {
    pub bucket: Arc<dyn KeyBucket>,
    pub key: Arc<dyn DomainKey>,
}

enum Stored {
    Live(Vec<u8>),
    Destroyed,
}

impl Stored {
    fn decode(bytes: &[u8]) -> std::result::Result<Self, KeyFailure> {
        if bytes == TOMBSTONE {
            Ok(Self::Destroyed)
        } else if let Some(ciphertext) = bytes.strip_prefix(LIVE) {
            Ok(Self::Live(ciphertext.to_vec()))
        } else {
            Err(KeyFailure::InvalidEnvelope(Anomaly::from_code(
                crate::errors::KEY_OBJECT,
                "A key bucket object is neither a generation nor a tombstone",
            )))
        }
    }

    fn live(ciphertext: &[u8]) -> Vec<u8> {
        [LIVE, ciphertext].concat()
    }

    /// What a slot's read says to the verified decisions.
    fn slot(stored: Option<&Self>) -> KeyState {
        match stored {
            None => KeyState::Absent,
            Some(Self::Live(_)) => KeyState::Live,
            Some(Self::Destroyed) => KeyState::Destroyed,
        }
    }
}

/// `KeyService` for one storage domain on a primary and a replica key bucket.
pub struct BucketKeyService {
    entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    service_id: ServiceId,
    domain: StorageDomain,
    primary: Medium,
    replica: Medium,
    /// What these media can guarantee while they show no drift.
    ceiling: Qualification,
    drifted: Mutex<bool>,
    masters: Leases<ServiceGeneration, DataKey>,
}

impl BucketKeyService {
    /// Separates the retirement capability for pass D's `Disposer` (Pass L X13).
    pub fn with_retirement(self) -> (Arc<Self>, KeyRetirement) {
        KeyRetirement::for_service(self)
    }

    /// Reads both media and refuses to open on drift. In the recovery region
    /// the caller passes the recovery bucket as `primary`.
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
            domain,
            primary,
            replica,
            ceiling,
            drifted: Mutex::new(true),
            masters: Leases::new(crate::keyrings::key_runtime(effects).lease_clock(), effects.monotonic().clone()),
        };
        service.requalify().await?;
        Ok(service)
    }

    pub fn domain(&self) -> &StorageDomain {
        &self.domain
    }

    /// Re-reads both media. On drift the service stops creating and
    /// destroying until a later check passes, and the drift is returned.
    pub(crate) async fn requalify(&self) -> Result<Qualification> {
        let checked = self.check().await;
        *self.drifted.lock() = checked.is_err();
        checked.map(|()| self.ceiling)
    }

    async fn check(&self) -> Result<()> {
        let (primary, replica) = (
            self.primary.bucket.posture().await?,
            self.replica.bucket.posture().await?,
        );
        let (primary_key, replica_key) = (
            self.primary.key.posture().await?,
            self.replica.key.posture().await?,
        );
        let mut drift = pair_drift(&primary, &replica);
        for (role, key, bucket) in [
            ("primary", &primary_key, &primary),
            ("replica", &replica_key, &replica),
        ] {
            if !(key.multi_region && key.enabled && key.symmetric) {
                drift.push(format!(
                    "{role} domain key is not an enabled symmetric multi-Region key"
                ));
            }
            if key.region != bucket.region {
                drift.push(format!("{role} domain key and bucket are in different regions"));
            }
        }
        if primary_key.key_id != replica_key.key_id {
            drift.push("the two domain keys are not replicas of one multi-Region key".to_owned());
        }
        if drift.is_empty() {
            Ok(())
        } else {
            Err(Anomaly::from_code(crate::errors::KEY_MEDIA_DRIFT, drift.join("; ")))
        }
    }

    fn require_qualified(&self) -> Result<()> {
        if *self.drifted.lock() {
            return Err(Anomaly::from_code(
                crate::errors::KEY_MEDIA_DRIFT,
                "The key buckets or domain key drifted; creation and destruction are refused",
            ));
        }
        Ok(())
    }

    fn object(&self, generation: ServiceGeneration) -> String {
        object_name(&self.domain, generation)
    }

    fn context(&self, generation: ServiceGeneration) -> EncryptionContext {
        encryption_context(&self.domain, generation)
    }

    async fn read(
        &self,
        bucket: &dyn KeyBucket,
        name: &str,
    ) -> std::result::Result<Option<Stored>, KeyFailure> {
        read_stored(bucket, name).await
    }

    async fn master(
        &self,
        generation: ServiceGeneration,
    ) -> std::result::Result<DataKey, KeyFailure> {
        unwrap_master(&self.masters, &self.primary, &self.domain, generation).await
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

    /// Binds `bytes` in the replica, or confirms it already holds them.
    async fn mirror(&self, name: &str, bytes: &[u8]) -> Result<()> {
        if self.replica.bucket.create(name, bytes).await? {
            return Ok(());
        }
        let held = self.replica.bucket.get(name).await?;
        // The bytes decide, so an object that does not decode differs like any other.
        let slot = match held.as_deref() {
            None => KeyState::Absent,
            Some(held) if held == TOMBSTONE => KeyState::Destroyed,
            Some(_) => KeyState::Live,
        };
        match key_state::mirror(slot, held.as_deref() == Some(bytes)) {
            MirrorKey::Held => Ok(()),
            MirrorKey::RefuseDestroyed => Err(KeyFailure::Destroyed.into()),
            MirrorKey::Diverged => Err(Anomaly::from_code(
                crate::errors::KEY_REPLICA_DIVERGED,
                "The replica key bucket holds a different generation under this name",
            )),
        }
    }
}

fn object_name(domain: &StorageDomain, generation: ServiceGeneration) -> String {
    let series = match generation.series {
        KeySeries::Tokens => "",
        KeySeries::RecoveryBuckets => "recovery/",
    };
    format!("keys/{domain}/{series}{}/{:020}", hex_bytes(&generation.space.0), generation.generation)
}

fn encryption_context(domain: &StorageDomain, generation: ServiceGeneration) -> EncryptionContext {
    BTreeMap::from([
        ("domain", domain.to_string()),
        ("database_id", hex_bytes(&generation.space.0)),
        ("generation", generation.generation.to_string()),
    ])
}

async fn read_stored(bucket: &dyn KeyBucket, name: &str) -> std::result::Result<Option<Stored>, KeyFailure> {
    match bucket.get(name).await {
        Ok(Some(bytes)) => Stored::decode(&bytes).map(Some),
        Ok(None) => Ok(None),
        Err(error) => Err(KeyFailure::Unavailable(error)),
    }
}

/// `generation`'s master as `medium` holds it, unwrapped under `medium`'s domain key and leased for at most
/// [`L_KEY`] from the start of the bucket read.
async fn unwrap_master(
    masters: &Leases<ServiceGeneration, DataKey>, medium: &Medium, domain: &StorageDomain, generation: ServiceGeneration,
) -> std::result::Result<DataKey, KeyFailure> {
    let slot = masters.slot(generation);
    let _guard = slot.lock().await;
    if let Some((master, _)) = slot.live() {
        return Ok(master);
    }
    let until = masters.now().saturating_add(L_KEY);
    let ciphertext = match read_stored(medium.bucket.as_ref(), &object_name(domain, generation)).await? {
        Some(Stored::Live(ciphertext)) => ciphertext,
        Some(Stored::Destroyed) => return Err(KeyFailure::Destroyed),
        None => return Err(KeyFailure::Unknown),
    };
    let plaintext = medium
        .key
        .decrypt(&ciphertext, &encryption_context(domain, generation))
        .await
        .map_err(KeyFailure::Unavailable)?;
    let mut master = DataKey::new([0; 32]);
    let bytes: &[u8; 32] = plaintext.as_slice().try_into()
        .map_err(|_| KeyFailure::InvalidEnvelope(Anomaly::from_code(
            crate::errors::KEY_OBJECT,
            "A stored generation does not decrypt to a 32-byte key",
        )))?;
    master.copy_from_slice(bytes);
    if !slot.store(master.clone(), until) {
        return Err(KeyFailure::Unavailable(Anomaly::from_code(
            Kind::Busy(BusyKind::Busy).code(),
            "The provider did not unwrap the generation within its serving lease",
        )));
    }
    Ok(master)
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
        Self { domain, medium, masters: Leases::new(crate::keyrings::key_runtime(effects).lease_clock(), effects.monotonic().clone()) }
    }

    pub fn domain(&self) -> &StorageDomain {
        &self.domain
    }

    /// [`BucketKeyService::derived_key`] from this region's medium alone.
    pub async fn derived_key(
        &self, generation: ServiceGeneration, purpose: &'static [u8], binding: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        derive(&unwrap_master(&self.masters, &self.medium, &self.domain, generation).await?, purpose, binding)
    }
}

#[async_trait]
impl KeyService for BucketKeyService {
    fn entropy(&self) -> &dyn logkeeper_contract::effects::Entropy { self.entropy.as_ref() }

    fn service_id(&self) -> ServiceId {
        self.service_id
    }

    fn qualification(&self) -> Qualification {
        if *self.drifted.lock() {
            Qualification::DRIFTED
        } else {
            self.ceiling
        }
    }


    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        self.require_qualified()?;
        let name = self.object(generation);
        loop {
            let stored = self
                .read(self.primary.bucket.as_ref(), &name)
                .await
                .map_err(Anomaly::from)?;
            match (key_state::create(Stored::slot(stored.as_ref())), stored) {
                (CreateKey::AlreadyLive, Some(Stored::Live(ciphertext))) => {
                    return self.mirror(&name, &Stored::live(&ciphertext)).await;
                }
                (CreateKey::RefuseDestroyed | CreateKey::AlreadyLive, _) => return Err(KeyFailure::Destroyed.into()),
                (CreateKey::Provision, _) => {
                    let master = random_key(self.entropy())?;
                    let ciphertext = self
                        .primary
                        .key
                        .encrypt(&*master, &self.context(generation))
                        .await?;
                    let bytes = Stored::live(&ciphertext);
                    if !self.primary.bucket.create(&name, &bytes).await? {
                        // Another creator bound the name first; adopt its generation.
                        continue;
                    }
                    self.mirror(&name, &bytes).await?;
                    return Ok(());
                }
            }
        }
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

    /// A generation the primary holds destroyed is destroyed only once the replica holds it destroyed too: a
    /// `destroy` that failed after the primary took its tombstone leaves the replica's copy readable, and
    /// `destroy_series` destroys a [`GenerationState::Destroying`] generation again.
    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        let name = self.object(generation);
        let serving = Stored::slot(self.read(self.primary.bucket.as_ref(), &name).await.map_err(Anomaly::from)?.as_ref());
        let recovery = match serving {
            KeyState::Destroyed => {
                Some(Stored::slot(self.read(self.replica.bucket.as_ref(), &name).await.map_err(Anomaly::from)?.as_ref()))
            }
            KeyState::Absent | KeyState::Live => None,
        };
        Ok(match key_state::regional(serving, recovery) {
            RegionalKey::Absent => GenerationState::Absent,
            RegionalKey::Live => GenerationState::Live,
            RegionalKey::Destroying => GenerationState::Destroying,
            RegionalKey::Destroyed => GenerationState::Destroyed,
        })
    }
}

#[async_trait]
impl RetirementBackend for BucketKeyService {
    async fn destroy_key(&self, generation: ServiceGeneration) -> Result<()> {
        self.require_qualified()?;
        let name = self.object(generation);
        let slot = self.masters.slot(generation);
        let _guard = slot.lock().await;
        slot.clear();
        self.primary.bucket.replace(&name, TOMBSTONE).await?;
        self.replica.bucket.replace(&name, TOMBSTONE).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{coord::SpaceId, error::UnavailableKind};

    use super::{memory::ReplaceFault, *};
    use crate::service::RetirementBackend;

    #[tokio::test]
    async fn generation_creation_refuses_before_writing_when_the_provider_cannot_draw() {
        use logkeeper_contract::effects::{Entropy, EntropyFailed};
        struct Refuse;
        impl Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), EntropyFailed> { Err(EntropyFailed) }
        }

        let host = rtdb_effects::system::effects();
        let effects = rtdb_effects::Effects::new(host.monotonic().clone(), host.wall().clone(), Arc::new(Refuse), None);
        let (primary, replica) = MemoryDomainKey::pair("k", "eu-north-1", "eu-west-1", host.entropy().clone()).unwrap();
        let service = BucketKeyService::open(
            StorageDomain::new("d").unwrap(),
            Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), key: Arc::new(primary) },
            Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), key: Arc::new(replica) },
            &effects,
        ).await.unwrap();
        let generation = ServiceGeneration::token(SpaceId([1; 32]), 1);
        assert!(service.create(generation).await.is_err());
        assert_eq!(service.state(generation).await.unwrap(), GenerationState::Absent);
    }

    /// The grants of the key buckets name these paths (`rtdb-cell/grants.tf`, `recovery_partners.tf`).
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
            let (primary, replica) = MemoryDomainKey::pair("k", serving, recovery, rtdb_effects::system::entropy()).unwrap();
            let bucket = MemoryBucket::new(recovery);
            bucket.set_posture(bucket_posture.clone());
            replica.set_posture(key_posture.clone());
            let opened = BucketKeyService::open(
                StorageDomain::new("d").unwrap(),
                Medium { bucket: Arc::new(MemoryBucket::new(serving)), key: Arc::new(primary) },
                Medium { bucket: Arc::new(bucket), key: Arc::new(replica) },
                &rtdb_effects::system::effects(),
            ).await;
            match opened {
                Ok(service) => assert!(admitted && service.qualification().replica_in_step, "{bucket_posture:?} {key_posture:?}"),
                Err(error) => assert!(!admitted && error.code == crate::errors::KEY_MEDIA_DRIFT, "{bucket_posture:?} {key_posture:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_regional_reader_derives_from_its_region_alone_and_nothing_once_destroyed() {
        let (primary_key, replica_key) = MemoryDomainKey::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let replica = Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), key: Arc::new(replica_key) };
        let domain = StorageDomain::new("d").unwrap();
        let service = BucketKeyService::open(
            domain.clone(), Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), key: Arc::new(primary_key) },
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
        primary_key: Arc<MemoryDomainKey>,
    }

    impl Media {
        async fn open() -> Self {
            let (primary_key, replica_key) = MemoryDomainKey::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
            let (primary, replica) = (Arc::new(MemoryBucket::new("eu-north-1")), Arc::new(MemoryBucket::new("eu-west-1")));
            let primary_key = Arc::new(primary_key);
            let service = BucketKeyService::open(
                StorageDomain::new("d").unwrap(),
                Medium { bucket: primary.clone(), key: primary_key.clone() },
                Medium { bucket: replica.clone(), key: Arc::new(replica_key) },
                &rtdb_effects::system::effects(),
            ).await.unwrap();
            Self { service, primary, replica, primary_key }
        }

        async fn assert_destroyed(&self, generation: ServiceGeneration) {
            assert_eq!(self.service.state(generation).await.unwrap(), GenerationState::Destroyed);
            for bucket in [&self.primary, &self.replica] {
                assert_eq!(bucket.get(&self.service.object(generation)).await.unwrap().as_deref(), Some(TOMBSTONE));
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
            assert!(unknown.code == Kind::Unavailable(UnavailableKind::OutcomeUnknown).code(), "{unknown:?}");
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
            StorageDomain::new("d").unwrap(), Medium { bucket: media.primary.clone(), key: media.primary_key.clone() },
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
        let (primary_key, replica_key) = MemoryDomainKey::pair("k", "eu-north-1", "eu-west-1", rtdb_effects::system::entropy()).unwrap();
        let primary = Medium { bucket: Arc::new(MemoryBucket::new("eu-north-1")), key: Arc::new(primary_key) };
        let replica = Medium { bucket: Arc::new(MemoryBucket::new("eu-west-1")), key: Arc::new(replica_key) };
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

        writer.destroy_key(generation).await.unwrap();
        let tick = std::time::Duration::from_nanos(1);
        clock.advance(L_KEY - tick);
        assert_eq!(reader.unwrap(generation, &wrapped, context).await.unwrap().as_slice(), key.as_slice());

        clock.advance(tick);
        assert!(matches!(reader.unwrap(generation, &wrapped, context).await, Err(KeyFailure::Destroyed)));
    }

}
