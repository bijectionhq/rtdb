//! Root objects, served via pure async [`ParentRoots::fetch_root_async`] (`RootFetchOutcome::{Found, Absent, Unavailable}`,
//! no spawned OS thread; Pass E §3.4 / I04-40) and bridged to Logkeeper's synchronous `Checkpoint::verify` [`RootFetch`]
//! trait via cache lookup and an optional host-provided fallback.
//!
//! Different parked and flushed checkpoints can name identical bytes.
//! Index by the stored checkpoint's full reference, including its original
//! pool and masking frontier. Logkeeper checks evidence after lookup.

use rtdb_unit_store::unit_store::UnitStore;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper_contract::{DbRef, FetchedRoot, Head, HeadReads, IdentityVerifier, RootFetch, RootReference};
use rtdb_budget::lru::Lru;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{ColdImage, RootNamed, object_keys_at, select_image};

/// The log a parent's head is read through, for the pool `DbRef` names, or `None` for a pool this node cannot reach.
pub type ParentLogs = Arc<dyn Fn(&DbRef) -> Option<Arc<dyn HeadReads>> + Send + Sync>;

/// Optional synchronous store/head fallback for hosts calling Logkeeper's synchronous [`RootFetch::fetch_root`].
pub type SyncFetchFallback = Arc<dyn Fn(&RootReference) -> Option<FetchedRoot> + Send + Sync>;

/// How long a fetch waits on the store's reads of one database's root objects.
pub const STORE_BOUND: Duration = Duration::from_secs(10);

const ROOT_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Typed result of an async root fetch (`Pass E §3.4`, I04-40).
#[derive(Clone, Debug)]
pub enum RootFetchOutcome {
    Found(FetchedRoot),
    Absent,
    Unavailable(Anomaly),
}

pub struct ParentRoots {
    cached: Mutex<Lru<RootReference, FetchedRoot>>,
    read: Option<HeadSource>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: Mutex<Option<Arc<UnitStore>>>,
    sync_fallback: Mutex<Option<SyncFetchFallback>>,
}

struct HeadSource {
    logs: ParentLogs,
    /// The cell CA's verifier, which a head read for its root is checked under.
    verifier: Arc<dyn IdentityVerifier>,
}

impl ParentRoots {
    /// Serves what is remembered, and the root objects of the store [`ParentRoots::read_objects`] gives it.
    pub fn cached() -> Self {
        Self {
            cached: Mutex::new(Lru::new(ROOT_CACHE_BYTES)),
            read: None,
            objects: Mutex::new(None),
            sync_fallback: Mutex::new(None),
        }
    }

    /// Also reads a root that neither the cache nor the store holds from its database's current head,
    /// checked under `verifier`.
    pub fn reading(logs: ParentLogs, verifier: Arc<dyn IdentityVerifier>) -> Self {
        Self { read: Some(HeadSource { logs, verifier }), ..Self::cached() }
    }

    /// Installs a host-provided synchronous fallback used only by Logkeeper's synchronous [`RootFetch::fetch_root`].
    pub fn set_sync_fallback(&self, fallback: SyncFetchFallback) {
        *self.sync_fallback.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(fallback);
    }

    /// Installs a host-provided synchronous fallback only if none is already installed.
    pub fn set_sync_fallback_if_absent(&self, fallback: SyncFetchFallback) {
        let mut slot = self.sync_fallback.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_none() {
            *slot = Some(fallback);
        }
    }

    /// Reads root objects from `store`, the domain's object store as its databases write through it.
    pub fn read_objects(&self, store: Arc<UnitStore>) {
        *self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(store);
    }

    /// The domain's currently attached object store, if any.
    pub fn object_store(&self) -> Option<Arc<UnitStore>> {
        self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    /// Remembers `head`'s root as `db`'s when `head` is `Cold` and its basis admits its `through` and chain.
    /// Called with the head a fork is created from and the head a database opens on.
    pub fn remember(&self, db: DbRef, head: &Head, verifier: &dyn IdentityVerifier) {
        let Some(root) = fetched_cold_head(&db, head, verifier) else { return };
        self.insert(root);
    }

    /// Remembers `db`'s root object `image`, read from the store: the root a fork inherits, or the one a fork child's
    /// basis names. Its chain is the one its basis derives ([`super::basis_chain`]).
    pub fn remember_object(&self, db: DbRef, image: &ColdImage) {
        if let Some(root) = checkpoint_root(&db, image) {
            self.insert(root);
        }
    }

    /// Fetches the exact checkpoint asynchronously without spawning an OS thread.
    pub async fn fetch_root_async(&self, key: &RootReference) -> RootFetchOutcome {
        let parent = &key.db;
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(key) {
            return RootFetchOutcome::Found(root.clone());
        }
        if let Some(store) = self.object_store() {
            match fetch_from_store(store.as_ref(), key).await {
                RootFetchOutcome::Found(root) => {
                    self.insert(root.clone());
                    return RootFetchOutcome::Found(root);
                }
                RootFetchOutcome::Unavailable(error) => return RootFetchOutcome::Unavailable(error),
                RootFetchOutcome::Absent => {}
            }
        }
        if let Some(read) = &self.read
            && let Some(log) = (read.logs)(parent)
        {
            match log.head(parent).await {
                Ok(Some(head)) => {
                    if let Some(root) = fetched_cold_head(parent, &head.value, read.verifier.as_ref())
                        && root.reference().as_ref() == Some(key)
                    {
                        self.insert(root.clone());
                        return RootFetchOutcome::Found(root);
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    return RootFetchOutcome::Unavailable(Anomaly::from_code(
                        crate::errors::ROOT_FETCH_UNAVAILABLE,
                        format!("A parent head read failed: {error:?}"),
                    ));
                }
            }
        }
        RootFetchOutcome::Absent
    }

    fn insert(&self, root: FetchedRoot) {
        let Some(key) = root.reference() else { return };
        let mut basis = Vec::new();
        root.basis.put(&mut basis);
        let weight = root.bytes.len().saturating_add(basis.len()).saturating_add(1024);
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert(key, root, weight);
    }
}

impl RootFetch for ParentRoots {
    fn fetch_root(&self, key: &RootReference) -> Option<FetchedRoot> {
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(key) {
            return Some(root.clone());
        }
        let fallback = self.sync_fallback.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()?;
        let root = fallback(key)?;
        if root.reference().as_ref() != Some(key) { return None; }
        self.insert(root.clone());
        Some(root)
    }
}

/// Read only objects at the requested physical position, including older publishers.
pub async fn fetch_from_store(store: &UnitStore, key: &RootReference) -> RootFetchOutcome {
    match stored(store, key).await {
        Ok(Some(root)) => RootFetchOutcome::Found(root),
        Ok(None) => RootFetchOutcome::Absent,
        Err(error) => {
            tracing::warn!(target: "rtdb_fold_persisted::durable_roots::fetch", code = %error.code.name, "A root object was not read");
            RootFetchOutcome::Unavailable(error)
        }
    }
}

async fn stored(store: &UnitStore, key: &RootReference) -> Result<Option<FetchedRoot>> {
    let id = Uuid::from_u128(key.db.db.0);
    let keys = object_keys_at(store, id, key.through).await?;
    let image = select_image(store, id, keys, Some(RootNamed::Checkpoint(key))).await?;
    Ok(image.and_then(|image| checkpoint_root(&key.db, &image)).filter(|root| root.reference().as_ref() == Some(key)))
}

fn checkpoint_root(owner: &DbRef, image: &ColdImage) -> Option<FetchedRoot> {
    let checkpoint = image.basis.checkpoint()?;
    if !checkpoint.db.same_database(owner) || checkpoint.last_masking != image.last_masking {
        return None;
    }
    image.decode().ok()?;
    Some(FetchedRoot {
        bytes: image.root.clone(), db: checkpoint.db.clone(), through: image.through,
        chain: image.chain(), basis: image.basis.clone(),
    })
}

/// A moved head retains the checkpoint's original pool.
pub fn fetched_cold_head(parent: &DbRef, head: &Head, verifier: &dyn IdentityVerifier) -> Option<FetchedRoot> {
    head.check_basis(parent, verifier, None).ok()?;
    checkpoint_root(parent, &ColdImage::of_cold_head(head)?)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{CellId, Heads, NoRoots, NodeId, RootBasis, Scope};
    use logkeeper_testkit::MemoryLog;

    use super::*;

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") }
    }

    fn parent() -> DbRef {
        rtdb_log::log_address::db_ref(&scope(), Uuid::from_u128(7))
    }

    /// A handle on a fresh register, and the verifier of its keepers' identities.
    fn log() -> (MemoryLog, Arc<dyn IdentityVerifier>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let verifier: Arc<dyn IdentityVerifier> = world.lock().unwrap().identities();
        (MemoryLog::handle(&world, [1; 32], NodeId(1), scope().cell, scope().pool, Arc::new(NoRoots)), verifier)
    }

    #[tokio::test]
    async fn park_and_flush_over_the_same_bytes_keep_independent_masking_frontiers() {
        use crate::durable_roots::{ColdRoot, RootRef, root_object};
        use logkeeper_contract::{Birth, Lsn, Next, Record, SealEnvelope, Sealed, root_digest};
        use rtdb_value::timestamp::Timestamp;

        let (log, verifier) = log();
        let db = parent();
        let birth = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        let cold = log.birth(&db, Birth::empty(db.db, birth.root)).await.unwrap();
        let wake = Next::Hot { checkpoint: None, last_allowed: None };
        let Sealed::Hot { head, writer } = log.seal(SealEnvelope::new(&db, cold.version, wake)).await.unwrap()
            else { panic!("expected a writer"); };
        let through = Lsn(2);
        writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"), [0; 32]),
            Record::plain(Bytes::from_static(b"two"), [0; 32])]).unwrap().await.unwrap();
        let root = ColdRoot::Root(RootRef {
            root_publish: rtdb_catalog::publish::RootPublish {
                frontier: rtdb_value::coord::Version(42), through: rtdb_value::coord::Lsn(2), root: [3; 32],
                codec: 1, chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
                reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            },
            through, last_masking: Lsn(0), depth: 0, owed: Vec::new(),
        });
        let bytes = root.encode().unwrap();
        let flush = writer.checkpoint(through, root_digest(&bytes), Lsn(0)).unwrap();
        let flushed = ColdImage::of(&root, RootBasis::Checkpoint(Box::new(flush.clone()))).unwrap();
        let park = Next::Park { root: bytes.clone(), through, chain: flush.chain, last_masking: Lsn(2) };
        let parked = log.seal(SealEnvelope::new(&db, head.version, park)).await.unwrap().into_head();
        let sealed = parked.value.checkpoint().unwrap();
        let image = ColdImage::of_cold_head(&parked.value).unwrap();
        assert_eq!(sealed.root, flush.root);
        assert_eq!(sealed.chain, flush.chain);
        assert_eq!(sealed.last_masking, Lsn(2));

        let remembered = ParentRoots::cached();
        remembered.remember(db.clone(), &parked.value, verifier.as_ref());
        remembered.remember_object(db.clone(), &flushed);
        let mut wrong = flush.reference();
        wrong.last_masking = Lsn(1);
        assert!(remembered.fetch_root(&wrong).is_none());
        for cp in [&flush, sealed] {
            assert_eq!(cp.verify(verifier.as_ref(), &remembered).unwrap().bytes, bytes);
        }

        let reader: Arc<dyn HeadReads> = Arc::new(log);
        let roots = ParentRoots::reading(Arc::new(move |_| Some(reader.clone())), verifier.clone());
        assert!(matches!(roots.fetch_root_async(&flush.reference()).await, RootFetchOutcome::Absent));
        assert!(matches!(roots.fetch_root_async(&sealed.reference()).await, RootFetchOutcome::Found(_)));

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        for (publisher, image) in [(1, &flushed), (2, &image)] {
            let encoded = image.object().encode().unwrap();
            root_object(Uuid::from_u128(db.db.0), through, publisher, &encoded).unwrap()
                .write(store.as_ref(), encoded).await.unwrap();
        }
        let reopened = ParentRoots::cached();
        reopened.read_objects(store);
        for cp in [sealed, &flush] {
            assert!(matches!(reopened.fetch_root_async(&cp.reference()).await, RootFetchOutcome::Found(_)));
            assert_eq!(cp.verify(verifier.as_ref(), &reopened).unwrap().reference(), Some(cp.reference()));
        }
        assert!(matches!(reopened.fetch_root_async(&wrong).await, RootFetchOutcome::Absent));
        let mut other = flush.reference();
        other.db.db = logkeeper_contract::DbId(8);
        assert!(matches!(reopened.fetch_root_async(&other).await, RootFetchOutcome::Absent));

        // Keep exactly two entries and touch the older one before a third insert.
        let first = reopened.fetch_root(&flush.reference()).unwrap();
        let second = reopened.fetch_root(&sealed.reference()).unwrap();
        let mut basis = Vec::new();
        first.basis.put(&mut basis);
        second.basis.put(&mut basis);
        let capacity = 2 * (bytes.len() + 1024) + basis.len();
        let bounded = ParentRoots { cached: Mutex::new(Lru::new(capacity)), ..ParentRoots::cached() };
        bounded.insert(first);
        bounded.insert(second.clone());
        assert!(bounded.fetch_root(&flush.reference()).is_some());
        let mut third = sealed.clone();
        third.last_masking = Lsn(1);
        bounded.insert(FetchedRoot { basis: RootBasis::Checkpoint(Box::new(third.clone())), ..second });
        assert!(bounded.fetch_root(&flush.reference()).is_some());
        assert!(bounded.fetch_root(&sealed.reference()).is_none());
        assert!(bounded.fetch_root(&third.reference()).is_some());

        let fallback = ParentRoots::cached();
        let unrelated = reopened.fetch_root(&sealed.reference()).unwrap();
        fallback.set_sync_fallback(Arc::new(move |_| Some(unrelated.clone())));
        assert!(fallback.fetch_root(&flush.reference()).is_none());
        assert!(fallback.fetch_root(&sealed.reference()).is_some());
    }
}
