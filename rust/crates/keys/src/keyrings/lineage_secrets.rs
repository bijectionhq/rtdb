//! Lineage keys: one per fork family, wrapped by KMS and stored in the key home. A fork shares its parent's lineage key
//! and keyrings, so a change to a keyring reaches every member of the family with nothing running.

use std::{convert::Infallible, sync::Arc, time::Duration};

use keyhome::{Change, Error, Held, Key32, KeyHome, Kms, LeaseClock, PrimaryReader, RecoveryReplica, Result};
use logkeeper_proto::Bucket;
use rtdb_effects::plan::drive;
use rtdb_domain::erasure_assurance::ErasureAssurance;
use rtdb_value::ordered_hex::hex_bytes;

use super::{LineageId, LineageKey, custody, leases::{self, KeyReads, LeaseUse, Leases, UNLEASED}, page};
use crate::bucket::{KeyBucket, pair_drift};
use crate::{family_key_run::{self, Ask, Told}, key_state::KeyState, lease_run, names::directory::LINEAGES};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_secrets_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_secrets_w41_step;
use lineage_secrets_step as step;

/// What the opener of a key home knows of its two buckets.
#[derive(Clone)]
pub enum HomeMedium {
    /// Nothing is claimed.
    Unstated,
    /// Both buckets are directories.
    LocalFiles,
    /// Both buckets are said to lie in an object store. The home reads these postures of the same two buckets before it
    /// states so, and does not open where they show otherwise.
    ObjectStore { primary: Arc<dyn KeyBucket>, replica: Arc<dyn KeyBucket> },
}

impl HomeMedium {
    /// The class of assurance that this medium supports. The two-bucket checks stay here, and only their verdict leaves.
    async fn assurance(&self, primary: &str, replica: &str) -> Result<Option<ErasureAssurance>> {
        let (first, second) = match self {
            Self::Unstated => return Ok(None),
            Self::LocalFiles => return Ok(Some(ErasureAssurance::Local)),
            Self::ObjectStore { primary, replica } => (primary, replica),
        };
        let unread = |error: rtdb_value::error::Anomaly| Error::Unavailable(format!("A key bucket's settings cannot be read: {error}"));
        let (first, second) = (first.posture().await.map_err(unread)?, second.posture().await.map_err(unread)?);
        let mut drift = pair_drift(&first, &second);
        let own = step::own_buckets(first.object_store.as_deref() == Some(primary), second.object_store.as_deref() == Some(replica));
        if step::is_attested(step::drifts_with(drift.len(), own)) { return Ok(Some(ErasureAssurance::DistributedAttested)); }
        if !own {
            drift.push("the settings are not those of the key home's two buckets".to_owned());
        }
        Err(Error::Invalid(drift.join("; ")))
    }
}

/// The two-region key home. Only lineage-key destruction uses the raw bucket deletes.
///
/// It answers a read in one of two ways, and the answer's type says which:
///
/// - `home` serves. It falls back to the secondary while the primary is unreachable, so an answer may lag the
///   primary by every change whose follow has not succeeded.
/// - `primary` decides. It is a one-bucket reader over the primary bucket alone, so it answers what the primary holds
///   or refuses. Whatever destroys, collects, retires or skips on the strength of a key object reads it here.
pub struct PublicationKeyHome {
    segments: logkeeper_segment_keys::SegmentKeyHome,
    primary: PrimaryReader,
    assurance: Option<ErasureAssurance>,
}

impl PublicationKeyHome {
    /// Opens over any two buckets and states nothing about them.
    pub async fn open(
        domain: &str,
        primary: Arc<dyn Bucket>,
        replica: Arc<dyn Bucket>,
        runtime: keyhome::KeyRuntime,
    ) -> Result<Self> {
        Self::open_on(domain, primary, replica, &HomeMedium::Unstated, runtime).await
    }

    pub async fn open_on(
        domain: &str,
        primary: Arc<dyn Bucket>,
        replica: Arc<dyn Bucket>,
        medium: &HomeMedium,
        runtime: keyhome::KeyRuntime,
    ) -> Result<Self> {
        let assurance = medium.assurance(primary.name(), replica.name()).await?;
        let primary: Arc<dyn keyhome::KeyBucket> = Arc::new(logkeeper_segment_keys::ProtoBucket(primary));
        let replica = Arc::new(logkeeper_segment_keys::ProtoBucket(replica));
        let deciding = PrimaryReader::open(domain, Arc::clone(&primary))?;
        let segments = logkeeper_segment_keys::SegmentKeyHome::open(
            domain, primary, replica, keyhome::ReplicaPolicy::DeferredFollow, runtime,
        ).await?;
        Ok(Self { segments, primary: deciding, assurance })
    }

    pub fn storage(&self) -> &Arc<KeyHome> { self.segments.home() }

    pub fn segments(&self) -> &logkeeper_segment_keys::SegmentKeyHome { &self.segments }

    /// What it can assure of a destroyed key, `None` where the opener claimed nothing.
    pub fn assurance(&self) -> Option<ErasureAssurance> {
        self.assurance
    }
}

fn path(lineage: LineageId) -> String {
    format!("{LINEAGES}/{}", hex_bytes(&lineage.0))
}

/// What both buckets hold under one name, once they agree.
pub(crate) fn held_state(held: &Held<'_>) -> KeyState {
    match held {
        Held::Absent => KeyState::Absent,
        Held::Live(_) => KeyState::Live,
        Held::Retired => KeyState::Destroyed,
    }
}

/// Why no key stands at `path`.
fn not_kept(refusal: family_key_run::Refusal<Error>, path: &str) -> Error {
    match refusal {
        family_key_run::Refusal::Failed(error) => error,
        family_key_run::Refusal::Destroyed => Error::Punctured,
        family_key_run::Refusal::Missing => Error::NotFound(path.to_owned()),
        family_key_run::Refusal::Other => Error::Conflict,
        family_key_run::Refusal::Stray => unordered(),
    }
}

/// Why the key of `lineage` was not leased.
fn not_leased(refusal: lease_run::Refusal<Error>, lineage: LineageId) -> Error {
    match refusal {
        lease_run::Refusal::Failed(error) => error,
        lease_run::Refusal::Absent => Error::NotFound(path(lineage)),
        lease_run::Refusal::Destroyed => Error::Punctured,
        lease_run::Refusal::Late => Error::Busy("lineage key lease elapsed during unwrap".into()),
        lease_run::Refusal::Stray => unordered(),
    }
}

fn unordered() -> Error { Error::Invalid("a step on a lineage key got the answer of another step".into()) }

fn context(lineage: LineageId) -> Vec<u8> {
    step::bound_to(b"rtdb/keyhome/lineage/v1/", &lineage.0)
}

/// A lost source domain's lineage keys as its key replica holds them, opened in the recovery region alone: the
/// replica bucket read through `keyhome::RecoveryReplica` (the primary bucket's region is gone, so the two-bucket
/// [`KeyHome`] cannot open) and unwrapped under the domain KMS key's regional replica.
///
/// It reads only: it creates, adopts and retires nothing, and a lineage key whose retirement was acknowledged reads
/// [`Error::Punctured`] here too. It hands a key only to the recovery authority, which adopts it under the
/// replacement's own key home.
pub struct ReplicaLineageKeys {
    replica: RecoveryReplica,
    kms: Arc<dyn Kms>,
}

impl ReplicaLineageKeys {
    /// `replica`, the source domain's replica bucket in this region, and `kms`, the domain key's replica here.
    pub fn new(replica: RecoveryReplica, kms: Arc<dyn Kms>) -> Self {
        Self { replica, kms }
    }

    /// The domain whose replica this reads.
    pub fn domain(&self) -> &str {
        self.replica.scope()
    }

    /// The key of the family `founder` founded, for a recovery authority to hand to the replacement's key home.
    pub async fn opened_for_recovery(&self, founder: Uuid) -> Result<LineageKey> {
        Ok(LineageKey::new(founder, self.key(LineageId(founder.into_bytes())).await?))
    }

    /// `lineage`'s key, read from the replica and unwrapped now: nothing is cached past the call.
    async fn key(&self, lineage: LineageId) -> Result<Key32> {
        let Some(stored) = self.replica.read(&path(lineage)).await? else {
            return Err(Error::NotFound(path(lineage)));
        };
        self.kms.unwrap(&context(lineage), stored.payload()).await
    }
}

pub struct LineageSecrets {
    home: Arc<PublicationKeyHome>,
    kms: Arc<dyn Kms>,
    leases: Leases<LineageId, Key32>,
}

/// The stored key of one family.
struct LineageReads<'a> {
    secrets: &'a LineageSecrets,
    lineage: LineageId,
}

impl<'a> KeyReads for LineageReads<'a> {
    type Wrapped = keyhome::StoredKey<'a>;
    type Key = Key32;
    type Error = Error;

    async fn read(&self) -> Result<leases::Held<keyhome::StoredKey<'a>>> {
        let secrets: &'a LineageSecrets = self.secrets;
        match secrets.home().read(&path(self.lineage)).await {
            Ok(Some(stored)) => Ok(leases::Held::Live(stored)),
            Ok(None) => Ok(leases::Held::Absent),
            Err(Error::Punctured) => Ok(leases::Held::Destroyed),
            Err(error) => Err(error),
        }
    }

    async fn open(&self, stored: keyhome::StoredKey<'a>) -> Result<(Key32, Duration)> {
        Ok((self.secrets.kms.unwrap(&context(self.lineage), stored.payload()).await?, UNLEASED))
    }
}

/// A key that is to stand in the key home.
enum Kept<'a> {
    /// A new one for a family.
    Family(LineageId),
    /// The one that a family had in another Cell.
    Brought(LineageId, &'a Key32),
    /// A new one for a custody group, under the family's key and bound to `context`.
    Custody { lineage: LineageId, context: Vec<u8> },
}

impl LineageSecrets {
    pub fn new(home: Arc<PublicationKeyHome>, kms: Arc<dyn Kms>) -> Self {
        let clock = home.storage().runtime().lease_clock();
        Self::with_clock(home, kms, clock)
    }

    pub fn with_clock(
        home: Arc<PublicationKeyHome>,
        kms: Arc<dyn Kms>,
        clock: Arc<dyn LeaseClock>,
    ) -> Self {
        Self {
            leases: Leases::new(clock, home.storage().runtime().monotonic.clone()),
            home,
            kms,
        }
    }

    pub(super) fn clock(&self) -> &Arc<dyn LeaseClock> { self.leases.clock() }

    pub(super) fn home(&self) -> &KeyHome {
        self.home.storage()
    }

    /// [`PublicationKeyHome::assurance`].
    pub fn erasure_assurance(&self) -> Option<ErasureAssurance> {
        self.home.assurance()
    }

    /// The primary bucket alone: it never answers from the secondary, and refuses while the primary is unreachable.
    pub(super) fn primary(&self) -> &PrimaryReader {
        &self.home.primary
    }

    /// Creates the lineage key or settles the existing key in both buckets.
    pub async fn create(&self, lineage: LineageId) -> Result<()> {
        self.keep(&path(lineage), &Kept::Family(lineage)).await
    }

    /// Holds `key`, a fork family's lineage key recovered from a lost Cell, as `lineage`'s key wrapped under this home's
    /// KMS, so this Cell's erasure and disposal reach it like any family key here.
    /// A retry finds the same key; another key already held refuses [`Error::Conflict`] and a retired family
    /// [`Error::Punctured`], so an adoption never replaces or revives a family key.
    pub(crate) async fn adopt(&self, lineage: LineageId, key: &Key32) -> Result<()> {
        self.keep(&path(lineage), &Kept::Brought(lineage, key)).await
    }

    /// [`Self::adopt`] for the key a recovery authority opened for its certified founder.
    pub async fn adopt_recovered(&self, key: &LineageKey) -> Result<()> {
        self.adopt(LineageId(key.founder().into_bytes()), &key.key).await
    }

    /// Whether the family key of `lineage` is live in both buckets.
    pub async fn held(&self, lineage: LineageId) -> Result<bool> {
        Ok(lineage_secrets_w41_step::is_live(held_state(&self.home().commit(&path(lineage), Change::Keep).await?.held)))
    }

    async fn keep(&self, path: &str, key: &Kept<'_>) -> Result<()> {
        let Ok(end) = drive(family_key_run::begin(matches!(key, Kept::Brought(..))), |ask| async move {
            Ok::<_, Infallible>(self.answer(path, key, ask).await.unwrap_or_else(Told::Failed))
        }).await;
        end.map_err(|refusal| not_kept(refusal, path))
    }

    async fn answer(&self, path: &str, key: &Kept<'_>, ask: Ask) -> Result<Told<Error>> {
        use subtle::ConstantTimeEq as _;

        Ok(match (ask, key) {
            (Ask::Look, _) => Told::Slot(held_state(&self.home().commit(path, Change::Keep).await?.held)),
            (Ask::Offer, key) => {
                let wrapped = self.wrapped(key).await?;
                Told::Slot(held_state(&self.home().commit(path, Change::Create(&wrapped)).await?.held))
            }
            (Ask::Compare, Kept::Brought(lineage, key)) => {
                Told::Same(bool::from(self.key(*lineage).await?.as_bytes().ct_eq(key.as_bytes())))
            }
            (Ask::Compare, Kept::Family(_) | Kept::Custody { .. }) => return Err(unordered()),
        })
    }

    async fn wrapped(&self, key: &Kept<'_>) -> Result<Vec<u8>> {
        let entropy = self.home().runtime().entropy.as_ref();
        match key {
            Kept::Family(lineage) => self.kms.wrap(&context(*lineage), &Key32::draw(entropy)?).await,
            Kept::Brought(lineage, key) => self.kms.wrap(&context(*lineage), key).await,
            Kept::Custody { lineage, context } => {
                keyhome::seal(&self.key(*lineage).await?, context, Key32::draw(entropy)?.as_bytes(), entropy)
            }
        }
    }

    /// Confirms destruction in both buckets before reporting retirement.
    pub async fn retired(&self, lineage: LineageId) -> Result<bool> {
        Ok(matches!(self.home().commit(&path(lineage), Change::Keep).await?.held, Held::Retired))
    }

    /// The key of the family `founder` founded, for a recovery authority to hand to the replacement's key home.
    pub async fn opened_for_recovery(&self, founder: Uuid) -> Result<LineageKey> {
        Ok(LineageKey::new(founder, self.key(LineageId(founder.into_bytes())).await?))
    }

    /// `lineage`'s key, unwrapped at most [`keyhome::KEY_LEASE`] ago on the lease clock; concurrent callers share one unwrap. It
    /// never leaves the crate.
    pub(crate) async fn key(&self, lineage: LineageId) -> Result<Key32> {
        Ok(self.leased(lineage, LeaseUse::Now).await?.0)
    }

    /// `lineage`'s key to open a key that is leased itself, and the end of its lease, which that lease may not pass.
    pub(super) async fn opening_key(&self, lineage: LineageId) -> Result<(Key32, Duration)> {
        self.leased(lineage, LeaseUse::Opening).await
    }

    async fn leased(&self, lineage: LineageId, purpose: LeaseUse) -> Result<(Key32, Duration)> {
        let slot = self.leases.slot(lineage);
        let _guard = slot.lock().await;
        slot.serve(&LineageReads { secrets: self, lineage }, purpose).await.map_err(|refusal| not_leased(refusal, lineage))
    }

    /// A secret shared by every database of `lineage`'s family, derived from its lineage key, for keyed hashes such as
    /// row iids. It is underivable once the lineage key is deleted.
    pub async fn lineage_secret(&self, lineage: LineageId) -> Result<Key32> {
        Ok(page::expand(
            b"rtdb/keyhome/lineage-secret/v1",
            self.key(lineage).await?.as_bytes(),
            &[&lineage.0[..]],
        ))
    }

    /// Retires the family key in both buckets once the last member is disposed.
    pub async fn delete(&self, lineage: LineageId) -> Result<()> {
        let slot = self.leases.slot(lineage);
        let _guard = slot.lock().await;
        slot.clear();
        self.home().commit(&path(lineage), Change::Retire).await.map(drop)
    }

    /// Creates `group`'s key, or keeps the one a concurrent creator stored first; refuses [`Error::Punctured`] for a
    /// revoked group. A key already stored is brought into the secondary before this succeeds.
    pub async fn create_custody(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<()> {
        let path = custody::path(&hex_bytes(&lineage.0), origin, group);
        self.keep(&path, &Kept::Custody { lineage, context: custody::context(lineage.0, origin, group) }).await
    }

    /// `group`'s key; [`Error::Punctured`] once it was revoked, and `None` where it was never created.
    pub async fn custody_key(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<Option<Key32>> {
        let Some(stored) = self
            .home()
            .read(&custody::path(&hex_bytes(&lineage.0), origin, group))
            .await?
        else {
            return Ok(None);
        };
        let lineage_key = self.key(lineage).await?;
        let bytes = keyhome::open(
            &lineage_key,
            &custody::context(lineage.0, origin, group),
            stored.payload(),
        )?;
        let bytes: [u8; 32] = bytes
            .try_into()
            .map_err(|_| Error::Corrupt("a custody key is 32 bytes".into()))?;
        Ok(Some(Key32::new(bytes)))
    }

    /// Revokes `group`: its key is overwritten by a tombstone in both buckets. Revoking a revoked group succeeds.
    pub async fn revoke_custody(
        &self,
        lineage: LineageId,
        origin: [u8; 16],
        group: [u8; 16],
    ) -> Result<()> {
        self.home()
            .commit(&custody::path(&hex_bytes(&lineage.0), origin, group), Change::Retire)
            .await.map(drop)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::{AtomicBool, Ordering}, time::Duration};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use keyhome::{MemoryKms};
    use logkeeper_proto::{Condition, Objects, RegisterError, Tag, Versioning};
    use tokio::sync::Notify;

    use super::*;

    struct DelayedCreateFollow {
        bucket: crate::register_media::RegisterMedia,
        first_put: AtomicBool,
        started: Notify,
        resume: Notify,
    }

    impl Objects for DelayedCreateFollow {
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.bucket.get(path)
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if self.first_put.swap(false, Ordering::SeqCst) {
                    self.started.notify_one();
                    self.resume.notified().await;
                }
                self.bucket.put_if(path, bytes, condition).await
            })
        }
    }

    impl Bucket for DelayedCreateFollow {
        fn name(&self) -> &str { self.bucket.name() }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
            self.bucket.versioning()
        }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
            self.bucket.list(prefix)
        }
    }

    #[tokio::test]
    async fn a_key_home_is_attested_only_by_the_clean_settings_of_its_own_two_buckets() {
        use crate::bucket::{BucketPosture, MemoryBucket};
        let posture = |name: &str, region: &str| BucketPosture {
            region: region.into(), versioning_never_enabled: true, replication: false, object_lock: false, object_store: Some(name.into()),
        };
        let open = async |medium: HomeMedium| {
            let (primary, replica) = (Arc::new(crate::register_media::RegisterMedia::memory("a")), Arc::new(crate::register_media::RegisterMedia::memory("b")));
            PublicationKeyHome::open_on("test", primary, replica, &medium, keyhome::KeyRuntime::host()).await.map(|home| home.assurance())
        };
        let stored = async |first: BucketPosture, second: BucketPosture| {
            let bucket = |posture: BucketPosture| {
                let bucket = MemoryBucket::new(posture.region.clone());
                bucket.set_posture(posture);
                Arc::new(bucket)
            };
            open(HomeMedium::ObjectStore { primary: bucket(first), replica: bucket(second) }).await
        };
        assert_eq!(open(HomeMedium::Unstated).await.unwrap(), None);
        assert_eq!(open(HomeMedium::LocalFiles).await.unwrap(), Some(ErasureAssurance::Local));
        let (first, second) = (posture("a", "north"), posture("b", "south"));
        assert_eq!(stored(first.clone(), second.clone()).await.unwrap(), Some(ErasureAssurance::DistributedAttested));
        for drifted in [
            BucketPosture { versioning_never_enabled: false, ..second.clone() },
            BucketPosture { replication: true, ..second.clone() },
            BucketPosture { object_lock: true, ..second.clone() },
            BucketPosture { region: "north".into(), ..second.clone() },
            BucketPosture { object_store: Some("another".into()), ..second.clone() },
            BucketPosture { object_store: None, ..second },
        ] {
            assert!(matches!(stored(first.clone(), drifted.clone()).await, Err(Error::Invalid(_))), "{drifted:?}");
        }
    }

    #[tokio::test]
    async fn an_adopted_family_key_derives_the_source_secret_and_is_destroyed_like_any_family_key() {
        let source = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("source", Arc::new(crate::register_media::RegisterMedia::memory("a")), Arc::new(crate::register_media::RegisterMedia::memory("b")), keyhome::KeyRuntime::host()).await.unwrap()),
            Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy())),
        );
        let partner = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("partner", Arc::new(crate::register_media::RegisterMedia::memory("c")), Arc::new(crate::register_media::RegisterMedia::memory("d")), keyhome::KeyRuntime::host()).await.unwrap()),
            Arc::new(MemoryKms::new(Key32::new([2; 32]), rtdb_effects::system::entropy())),
        );
        let lineage = LineageId([3; 16]);
        source.create(lineage).await.unwrap();
        let recovered = source.key(lineage).await.unwrap();

        partner.adopt(lineage, &recovered).await.unwrap();
        partner.adopt(lineage, &recovered).await.unwrap();
        assert_eq!(partner.lineage_secret(lineage).await.unwrap().as_bytes(), source.lineage_secret(lineage).await.unwrap().as_bytes());
        let stored = partner.home().read(&path(lineage)).await.unwrap().unwrap();
        assert_ne!(stored.payload(), source.home().read(&path(lineage)).await.unwrap().unwrap().payload(),
            "the partner wraps the family key under its own KMS");

        assert!(matches!(partner.adopt(lineage, &Key32::new([9; 32])).await, Err(Error::Conflict)));
        partner.delete(lineage).await.unwrap();
        assert!(partner.retired(lineage).await.unwrap());
        assert!(matches!(partner.adopt(lineage, &recovered).await, Err(Error::Punctured)));
    }

    #[tokio::test]
    async fn the_replica_alone_opens_a_lost_sources_lineage_key_and_never_a_retired_one() {
        let replica = Arc::new(crate::register_media::RegisterMedia::memory("replica"));
        let kms: Arc<dyn Kms> = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
        let source = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("source", Arc::new(crate::register_media::RegisterMedia::memory("primary")), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap()),
            Arc::clone(&kms),
        );
        let (live, retired) = (LineageId([3; 16]), LineageId([4; 16]));
        source.create(live).await.unwrap();
        source.create(retired).await.unwrap();
        source.delete(retired).await.unwrap();

        // The primary bucket's region is lost: only the replica and the KMS key's replica remain.
        let recovered = ReplicaLineageKeys::new(RecoveryReplica::open("source", Arc::new(logkeeper_segment_keys::ProtoBucket(replica.clone()))).unwrap(), Arc::clone(&kms));
        assert_eq!(recovered.domain(), "source");
        assert_eq!(recovered.key(live).await.unwrap().as_bytes(), source.key(live).await.unwrap().as_bytes());
        assert!(matches!(recovered.key(retired).await, Err(Error::Punctured)), "an acknowledged retirement stays");
        assert!(matches!(recovered.key(LineageId([5; 16])).await, Err(Error::NotFound(_))));

        let other_domain = ReplicaLineageKeys::new(RecoveryReplica::open("other", Arc::new(logkeeper_segment_keys::ProtoBucket(replica))).unwrap(), kms);
        assert!(matches!(other_domain.key(live).await, Err(Error::NotFound(_))), "a replica opens only its own domain");
    }

    #[tokio::test]
    async fn a_late_create_follow_cannot_overwrite_a_lineage_tombstone() {
        let primary = Arc::new(crate::register_media::RegisterMedia::memory("primary"));
        let secondary = Arc::new(DelayedCreateFollow {
            bucket: crate::register_media::RegisterMedia::memory("secondary"), first_put: AtomicBool::new(true),
            started: Notify::new(), resume: Notify::new(),
        });
        let home = Arc::new(PublicationKeyHome::open("test", primary.clone(), secondary.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let keys = Arc::new(LineageSecrets::new(home, Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()))));
        let lineage = LineageId([2; 16]);
        let create = {
            let keys = Arc::clone(&keys);
            tokio::spawn(async move { keys.create(lineage).await })
        };
        tokio::time::timeout(Duration::from_secs(5), secondary.started.notified()).await
            .expect("the create reached the secondary put");
        assert!(keys.lineage_secret(lineage).await.is_ok());
        keys.delete(lineage).await.unwrap();
        secondary.resume.notify_one();
        create.await.unwrap().unwrap();

        let path = format!("keys/test/{}", path(lineage));
        let primary = primary.get(&path).await.unwrap().unwrap().0;
        let secondary = secondary.get(&path).await.unwrap().unwrap().0;
        assert_eq!(primary.as_ref(), b"RKX2");
        assert_eq!(secondary, primary);
        assert!(keys.retired(lineage).await.unwrap());
        assert_eq!(keys.create(lineage).await.unwrap_err(), Error::Punctured);
    }
}
