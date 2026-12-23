//! Lineage keys: one per fork family, wrapped by KMS and stored in the key home. A fork shares its parent's lineage key
//! and keyrings, so a change to a keyring reaches every member of the family with nothing running.

use std::sync::Arc;

use keyhome::{Change, Error, Held, Key32, KeyHome, Kms, L_KEY, LeaseClock, RecoveryReplica, Result};
use logkeeper_proto::Bucket;
use rtdb_value::ordered_hex::hex_bytes;

use super::{LineageId, LineageKey, custody, leases::Leases, page};
use crate::key_state::{self, CreateKey, KeyState};

/// The two-region key home. Only lineage-key destruction uses the raw bucket deletes.
///
/// It answers a read in one of two ways, and the answer's type says which:
///
/// - `home` serves. It falls back to the secondary while the primary is unreachable, so an answer may lag the
///   primary by every change whose follow has not succeeded.
/// - `primary` decides. It is a one-bucket reader over the primary bucket alone, so it answers what the primary holds
///   or refuses. Whatever destroys, collects, retires or skips on the strength of a key object reads it here.
pub struct PublicationKeyHome {
    home: Arc<KeyHome>,
    primary: RecoveryReplica,
}

impl PublicationKeyHome {
    pub async fn open(
        domain: &str,
        primary: Arc<dyn Bucket>,
        replica: Arc<dyn Bucket>,
        runtime: keyhome::KeyRuntime,
    ) -> Result<Self> {
        // The key home exports its one-bucket reader under the name of its first caller, a recovery region.
        let deciding = RecoveryReplica::open(domain, Arc::clone(&primary))?;
        Ok(Self { home: Arc::new(KeyHome::open(domain, primary, replica, runtime).await?), primary: deciding })
    }

    pub fn storage(&self) -> &Arc<KeyHome> {
        &self.home
    }
}

fn path(lineage: LineageId) -> String {
    format!("lineage/{}", hex_bytes(&lineage.0))
}

/// What both buckets hold under one name, once they agree.
fn slot(held: &Held<'_>) -> KeyState {
    match held {
        Held::Absent => KeyState::Absent,
        Held::Live(_) => KeyState::Live,
        Held::Retired => KeyState::Destroyed,
    }
}

fn context(lineage: LineageId) -> Vec<u8> {
    [&b"rtdb/keyhome/lineage/v1/"[..], &lineage.0].concat()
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
        self.replica.domain()
    }

    /// `lineage`'s key, read from the replica and unwrapped now: nothing is cached past the call.
    pub(crate) async fn key(&self, lineage: LineageId) -> Result<Key32> {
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

    /// The primary bucket alone: it never answers from the secondary, and refuses while the primary is unreachable.
    pub(super) fn primary(&self) -> &RecoveryReplica {
        &self.home.primary
    }

    /// Creates the lineage key or settles the existing key in both buckets.
    pub async fn create(&self, lineage: LineageId) -> Result<()> {
        let path = path(lineage);
        if !self.vacant(&path).await? { return Ok(()); }
        let key = Key32::draw(self.home().runtime().entropy.as_ref())?;
        let wrapped = self.kms.wrap(&context(lineage), &key).await?;
        self.create_key(&path, &wrapped).await
    }

    /// Holds `key`, a fork family's lineage key recovered from a lost Cell, as `lineage`'s key wrapped under this home's
    /// KMS, so this Cell's erasure and disposal reach it like any family key here.
    /// A retry finds the same key; another key already held refuses [`Error::Conflict`] and a retired family
    /// [`Error::Punctured`], so an adoption never replaces or revives a family key.
    pub(crate) async fn adopt(&self, lineage: LineageId, key: &Key32) -> Result<()> {
        let path = path(lineage);
        if !self.vacant(&path).await? { return self.require_held(lineage, key).await; }
        let wrapped = self.kms.wrap(&context(lineage), key).await?;
        self.create_key(&path, &wrapped).await?;
        // A concurrent creator or adopter may have stored its key first.
        self.require_held(lineage, key).await
    }

    /// [`Self::adopt`] for the key a recovery authority opened for its certified founder.
    pub async fn adopt_recovered(&self, key: &LineageKey) -> Result<()> {
        self.adopt(LineageId(key.founder().into_bytes()), &key.key).await
    }

    /// Whether the family key of `lineage` is live in both buckets.
    pub async fn held(&self, lineage: LineageId) -> Result<bool> {
        Ok(matches!(self.home().commit(&path(lineage), Change::Keep).await?.held, Held::Live(_)))
    }

    async fn require_held(&self, lineage: LineageId, key: &Key32) -> Result<()> {
        use subtle::ConstantTimeEq as _;
        let held = self.key(lineage).await?;
        if bool::from(held.as_bytes().ct_eq(key.as_bytes())) { Ok(()) } else { Err(Error::Conflict) }
    }

    /// Whether `path` still needs a key. A live key stays, and a retired one refuses: no later create revives it.
    async fn vacant(&self, path: &str) -> Result<bool> {
        match key_state::create(slot(&self.home().commit(path, Change::Keep).await?.held)) {
            CreateKey::Provision => Ok(true),
            CreateKey::AlreadyLive => Ok(false),
            CreateKey::RefuseDestroyed => Err(Error::Punctured),
        }
    }

    async fn create_key(&self, path: &str, payload: &[u8]) -> Result<()> {
        match key_state::create(slot(&self.home().commit(path, Change::Create(payload)).await?.held)) {
            CreateKey::AlreadyLive => Ok(()),
            CreateKey::RefuseDestroyed => Err(Error::Punctured),
            CreateKey::Provision => Err(Error::NotFound(path.to_owned())),
        }
    }

    /// Confirms destruction in both buckets before reporting retirement.
    pub async fn retired(&self, lineage: LineageId) -> Result<bool> {
        Ok(matches!(self.home().commit(&path(lineage), Change::Keep).await?.held, Held::Retired))
    }

    /// `lineage`'s key, unwrapped at most [`L_KEY`] ago on the lease clock; concurrent callers share one unwrap. It
    /// never leaves the crate.
    pub(crate) async fn key(&self, lineage: LineageId) -> Result<Key32> {
        let slot = self.leases.slot(lineage);
        let _guard = slot.lock().await;
        if let Some((key, _)) = slot.live() {
            return Ok(key);
        }
        let started = self.leases.now();
        let Some(stored) = self.home().read(&path(lineage)).await? else {
            return Err(Error::NotFound(path(lineage)));
        };
        let key = self.kms.unwrap(&context(lineage), stored.payload()).await?;
        if !slot.store(key.clone(), started.saturating_add(L_KEY)) {
            return Err(Error::Busy("lineage key lease elapsed during unwrap".into()));
        }
        Ok(key)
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
        if !self.vacant(&path).await? { return Ok(()); }
        let lineage_key = self.key(lineage).await?;
        let sealed = keyhome::seal(
            &lineage_key,
            &custody::context(lineage.0, origin, group),
            Key32::draw(self.home().runtime().entropy.as_ref())?.as_bytes(),
            self.home().runtime().entropy.as_ref(),
        )?;
        self.create_key(&path, &sealed).await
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
    use keyhome::{MemoryKeyBucket, MemoryKms};
    use logkeeper_proto::{Condition, Objects, RegisterError, Tag, Versioning};
    use tokio::sync::Notify;

    use super::*;

    struct DelayedCreateFollow {
        bucket: MemoryKeyBucket,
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

        fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
            self.bucket.delete(path)
        }
    }

    #[tokio::test]
    async fn an_adopted_family_key_derives_the_source_secret_and_is_destroyed_like_any_family_key() {
        let source = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("source", Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")), keyhome::KeyRuntime::host()).await.unwrap()),
            Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy())),
        );
        let partner = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("partner", Arc::new(MemoryKeyBucket::new("c")), Arc::new(MemoryKeyBucket::new("d")), keyhome::KeyRuntime::host()).await.unwrap()),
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
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let kms: Arc<dyn Kms> = Arc::new(MemoryKms::new(Key32::new([1; 32]), rtdb_effects::system::entropy()));
        let source = LineageSecrets::new(
            Arc::new(PublicationKeyHome::open("source", Arc::new(MemoryKeyBucket::new("primary")), replica.clone(), keyhome::KeyRuntime::host()).await.unwrap()),
            Arc::clone(&kms),
        );
        let (live, retired) = (LineageId([3; 16]), LineageId([4; 16]));
        source.create(live).await.unwrap();
        source.create(retired).await.unwrap();
        source.delete(retired).await.unwrap();

        // The primary bucket's region is lost: only the replica and the KMS key's replica remain.
        let recovered = ReplicaLineageKeys::new(RecoveryReplica::open("source", replica.clone()).unwrap(), Arc::clone(&kms));
        assert_eq!(recovered.domain(), "source");
        assert_eq!(recovered.key(live).await.unwrap().as_bytes(), source.key(live).await.unwrap().as_bytes());
        assert!(matches!(recovered.key(retired).await, Err(Error::Punctured)), "an acknowledged retirement stays");
        assert!(matches!(recovered.key(LineageId([5; 16])).await, Err(Error::NotFound(_))));

        let other_domain = ReplicaLineageKeys::new(RecoveryReplica::open("other", replica).unwrap(), kms);
        assert!(matches!(other_domain.key(live).await, Err(Error::NotFound(_))), "a replica opens only its own domain");
    }

    #[tokio::test]
    async fn a_late_create_follow_cannot_overwrite_a_lineage_tombstone() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let secondary = Arc::new(DelayedCreateFollow {
            bucket: MemoryKeyBucket::new("secondary"), first_put: AtomicBool::new(true),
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
