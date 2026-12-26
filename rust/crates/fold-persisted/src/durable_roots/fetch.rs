//! Passive, caller-owned root reads. The lookup key includes the original
//! pool and masking frontier. Only Logkeeper can complete the request
//! against the independently decoded object returned here.

#[path = "fetch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fetch_step;

use rtdb_unit_store::unit_store::UnitStore;
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use logkeeper_contract::{DbRef, FetchedRoot, Head, HeadReads, EvidenceVerifier, RootFetch, RootLookup, RootReference};
use rtdb_budget::lru::Lru;
use rtdb_value::error::{Anomaly, Result, Retry};
use tokio::{sync::Semaphore, time::timeout};
use uuid::Uuid;

use super::{ColdImage, RootNamed, object_keys_at, select_image};
use super::root_evidence::{Nothing, nothing_found, reads_again};

/// The log a parent's head is read through, for the pool `DbRef` names, or `None` for a pool this node cannot reach.
pub type ParentLogs = Arc<dyn Fn(&DbRef) -> Option<Arc<dyn HeadReads>> + Send + Sync>;

const ROOT_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_READS: usize = 16;
const READ_BOUND: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_millis(50);

pub struct ParentRoots {
    cached: Mutex<Lru<RootReference, FetchedRoot>>,
    read: Option<HeadSource>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: OnceLock<Arc<UnitStore>>,
    reads: Semaphore,
}

struct HeadSource {
    logs: ParentLogs,
    /// The cell CA's verifier, which a head read for its root is checked under.
    verifier: Arc<dyn EvidenceVerifier>,
}

impl ParentRoots {
    /// Serves what is remembered, and the root objects of the store [`ParentRoots::read_objects`] gives it.
    pub fn cached() -> Self {
        Self {
            cached: Mutex::new(Lru::new(ROOT_CACHE_BYTES)),
            read: None,
            objects: OnceLock::new(),
            reads: Semaphore::new(MAX_READS),
        }
    }

    /// Also reads a root that neither the cache nor the store holds from its database's current head,
    /// checked under `verifier`.
    pub fn reading(logs: ParentLogs, verifier: Arc<dyn EvidenceVerifier>) -> Self {
        Self { read: Some(HeadSource { logs, verifier }), ..Self::cached() }
    }

    /// Bind once before serving. Clones share this store and its remembered roots.
    /// A replacement store must start with its own empty cache, even during an in-flight read.
    pub fn read_objects(&self, store: Arc<UnitStore>) -> Result<()> {
        self.objects.set(store).map_err(|_| Anomaly::from_code(
            crate::errors::ROOT_STORE_BOUND, "The parent root cache already belongs to a storage domain",
        ))
    }

    /// Remembers `head`'s root as `db`'s when `head` is `Cold` and its basis admits its `through` and chain.
    /// Called with the head a fork is created from and the head a database opens on.
    pub fn remember(&self, db: DbRef, head: &Head, verifier: &dyn EvidenceVerifier) {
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

    fn remembered(&self, key: &RootReference) -> Option<FetchedRoot> {
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(key).cloned()
    }

    async fn read_once(&self, key: &RootReference) -> Result<Option<FetchedRoot>> {
        let store = self.objects.get();
        if let Some(store) = store
            && let Some(root) = stored(store, key).await?
        {
            return Ok(Some(root));
        }
        if let Some(root) = self.of_head(key).await? { return Ok(Some(root)); }
        match nothing_found(store.is_some()) {
            Nothing::Absent => Ok(None),
            Nothing::Unread => Err(Anomaly::from_code(
                crate::errors::ROOT_FETCH_UNAVAILABLE, "The parent root cache has no store to search yet",
            )),
        }
    }

    /// The root that the current head of its database holds, if `key` names it.
    async fn of_head(&self, key: &RootReference) -> Result<Option<FetchedRoot>> {
        let Some(read) = &self.read else { return Ok(None) };
        let log = (read.logs)(&key.db).ok_or_else(|| Anomaly::from_code(
            crate::errors::ROOT_FETCH_UNAVAILABLE, "The parent log is unavailable",
        ))?;
        let Some(head) = log.head(&key.db).await.map_err(rtdb_log::log_error)? else { return Ok(None) };
        let Some(image) = ColdImage::of_cold_head(&head.value) else { return Ok(None) };
        if !RootNamed::Checkpoint(key).names(&image)? {
            return Ok(None);
        }
        head.value.check_basis(&key.db, read.verifier.as_ref()).map_err(rtdb_log::log_error)?;
        checkpoint_root(&key.db, &image).map(Some).ok_or_else(|| super::malformed("invalid parent checkpoint image"))
    }

    async fn lookup(&self, key: &RootReference) -> RootLookup {
        if let Some(root) = self.remembered(key) {
            return RootLookup::Found(root);
        }
        // Saturation is a refusal, never an unbounded waiter queue.
        let Ok(_permit) = self.reads.try_acquire() else { return RootLookup::Unavailable };
        for made in 1..=2 {
            match timeout(READ_BOUND, self.read_once(key)).await {
                Ok(Ok(Some(root))) => {
                    self.insert(root.clone());
                    return RootLookup::Found(root);
                }
                Ok(Ok(None)) => return RootLookup::Absent,
                Ok(Err(error)) => {
                    tracing::warn!(code = %error.code.name, "Checkpoint read failed");
                    let Some(delay) = read_delay(made, &error) else { return RootLookup::Unavailable };
                    tokio::time::sleep(delay).await;
                }
                Err(_) if reads_again(made, true) => tokio::time::sleep(RETRY_DELAY).await,
                Err(_) => return RootLookup::Unavailable,
            }
            if let Some(root) = self.remembered(key) {
                return RootLookup::Found(root);
            }
        }
        RootLookup::Unavailable
    }

    fn insert(&self, root: FetchedRoot) {
        let Some(key) = root.reference() else { return };
        let mut basis = Vec::new();
        root.basis.put(&mut basis);
        let weight = fetch_step::cache_weight(root.bytes.len(), basis.len());
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert(key, root, weight);
    }
}

fn read_delay(made: u32, error: &Anomaly) -> Option<Duration> {
    let again = reads_again(made, error.retry() == Retry::Later);
    let requested = error.retry_after().unwrap_or_default();
    match fetch_step::retry_pause(again, requested.as_nanos(), RETRY_DELAY.as_nanos(), READ_BOUND.as_nanos()) {
        fetch_step::Pause::Stop => None,
        fetch_step::Pause::Minimum => Some(RETRY_DELAY),
        fetch_step::Pause::Requested => Some(requested),
    }
}

impl RootFetch for ParentRoots {
    fn fetch_root<'a>(&'a self, key: &'a RootReference) -> logkeeper_contract::BoxFuture<'a, RootLookup> {
        Box::pin(self.lookup(key))
    }
}

/// The roots a domain's store holds, for a caller that needs neither a cache nor a head read.
pub struct StoredRoots<'a>(pub &'a UnitStore);

impl RootFetch for StoredRoots<'_> {
    fn fetch_root<'a>(&'a self, key: &'a RootReference) -> logkeeper_contract::BoxFuture<'a, RootLookup> {
        Box::pin(async move {
            let read = timeout(READ_BOUND, stored(self.0, key)).await;
            match fetch_step::stored_answer(read) {
                fetch_step::Answer::Found(root) => RootLookup::Found(root),
                fetch_step::Answer::Absent => RootLookup::Absent,
                fetch_step::Answer::Unavailable => RootLookup::Unavailable,
            }
        })
    }
}

async fn stored(store: &UnitStore, key: &RootReference) -> Result<Option<FetchedRoot>> {
    let id = Uuid::from_u128(key.db.db.0);
    let keys = object_keys_at(store, id, key.through).await?;
    let image = select_image(store, id, keys, Some(RootNamed::Checkpoint(key))).await?;
    image.map(|image| checkpoint_root(&key.db, &image)
        .ok_or_else(|| super::malformed("invalid stored checkpoint image"))).transpose()
}

fn checkpoint_root(owner: &DbRef, image: &ColdImage) -> Option<FetchedRoot> {
    let checkpoint = image.basis.checkpoint()?;
    if !fetch_step::checkpoint_matches(checkpoint.db.same_database(owner), checkpoint.last_masking == image.last_masking) {
        return None;
    }
    image.decode().ok()?;
    Some(FetchedRoot {
        bytes: image.root.clone(), db: checkpoint.db.clone(), through: image.through,
        chain: image.chain(), basis: image.basis.clone(),
    })
}

/// A moved head retains the checkpoint's original pool.
fn fetched_cold_head(parent: &DbRef, head: &Head, verifier: &dyn EvidenceVerifier) -> Option<FetchedRoot> {
    head.check_basis(parent, verifier).ok()?;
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
    fn log() -> (MemoryLog, Arc<dyn EvidenceVerifier>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let verifier: Arc<dyn EvidenceVerifier> = world.lock().unwrap().identities();
        (MemoryLog::handle(&world, [1; 32], NodeId(1), scope().cell, scope().pool, Arc::new(NoRoots)), verifier)
    }

    struct Stalled {
        attempts: std::sync::atomic::AtomicUsize,
        active: Semaphore,
    }

    impl HeadReads for Stalled {
        fn head<'a>(&'a self, _: &'a DbRef) -> logkeeper_contract::BoxFuture<'a,
            logkeeper_contract::ReadResult<Option<logkeeper_contract::Versioned<Head>>>> {
            Box::pin(async move {
                self.attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _only = self.active.try_acquire().expect("previous attempt still running");
                std::future::pending().await
            })
        }

        fn fresh<'a>(&'a self, _: &'a DbRef) -> logkeeper_contract::BoxFuture<'a,
            logkeeper_contract::ReadResult<logkeeper_contract::Fresh>> {
            panic!("root lookup must only read the register")
        }

        fn feed<'a>(&'a self, _: &'a DbRef, _: logkeeper_contract::Lsn, _: usize) -> logkeeper_contract::BoxFuture<'a,
            logkeeper_contract::ReadResult<logkeeper_contract::Feed>> {
            panic!("root lookup must only read the register")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_releases_the_read_and_timeout_retries_without_leaking_work() {
        use logkeeper_contract::Lsn;
        use std::sync::atomic::Ordering;
        let (_, verifier) = log();
        let stalled = Arc::new(Stalled { attempts: Default::default(), active: Semaphore::new(1) });
        let source = stalled.clone();
        let roots = ParentRoots {
            reads: Semaphore::new(1),
            ..ParentRoots::reading(Arc::new(move |_| Some(source.clone())), verifier)
        };
        let key = RootReference { db: parent(), through: Lsn(3), chain: [2; 32], root: [3; 32], last_masking: Lsn(0) };
        let mut read = roots.fetch_root(&key);
        assert!(futures::poll!(&mut read).is_pending());
        assert_eq!(stalled.active.available_permits(), 0);
        assert!(matches!(roots.fetch_root(&key).await, RootLookup::Unavailable));
        drop(read);
        assert_eq!(stalled.active.available_permits(), 1);
        assert_eq!(roots.reads.available_permits(), 1);
        assert!(matches!(roots.fetch_root(&key).await, RootLookup::Unavailable));
        assert_eq!(stalled.attempts.load(Ordering::SeqCst), 3);
        assert_eq!(stalled.active.available_permits(), 1);
        assert_eq!(roots.reads.available_permits(), 1);
    }

    #[tokio::test]
    async fn park_and_flush_over_the_same_bytes_keep_independent_masking_frontiers() {
        use crate::durable_roots::{ColdRoot, RootRef, root_object};
        use logkeeper_contract::{Birth, Lsn, Next, Record, SealEnvelope, Sealed, root_digest};
        use rtdb_value::timestamp::Timestamp;

        let (log, verifier) = log();
        let db = parent();
        let birth = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        let cold = log.birth(&db, Birth::empty(db.db, birth.root)).await.unwrap();
        let wake = Next::Hot { checkpoint: None, last_allowed: None };
        let Sealed::Hot { head, writer } = log.seal(SealEnvelope::new(&db, cold.version, wake)).await.unwrap()
            else { panic!("expected a writer"); };
        let through = Lsn(2);
        writer.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"one"), [0; 32]),
            Record::plain(Bytes::from_static(b"two"), [0; 32])]).unwrap().await.unwrap();
        let root = ColdRoot::Root(RootRef {
            history: Default::default(),
            root_publish: rtdb_catalog::publish::RootPublish {
                frontier: rtdb_value::coord::Version(42), through: rtdb_value::coord::Lsn(2), root: [3; 32],
                chain: [0; 32], fold: [5; 32], t_through: Timestamp(113),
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
        assert!(matches!(remembered.fetch_root(&wrong).await, RootLookup::Unavailable), "no store was searched");
        for cp in [&flush, sealed] {
            assert_eq!(cp.verify(verifier.as_ref(), &remembered).await.unwrap().bytes, bytes);
        }

        let reader: Arc<dyn HeadReads> = Arc::new(log);
        let once = reader.clone();
        let failed = std::sync::atomic::AtomicBool::new(false);
        let retry = ParentRoots::reading(Arc::new(move |_| {
            failed.swap(true, std::sync::atomic::Ordering::SeqCst).then(|| once.clone())
        }), verifier.clone());
        assert_eq!(sealed.verify(verifier.as_ref(), &retry).await.unwrap().reference(), Some(sealed.reference()));
        let roots = ParentRoots::reading(Arc::new(move |_| Some(reader.clone())), verifier.clone());
        assert!(matches!(roots.fetch_root(&flush.reference()).await, RootLookup::Unavailable), "the head names another root");
        assert!(matches!(roots.fetch_root(&sealed.reference()).await, RootLookup::Found(_)));

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        for (publisher, image) in [(1, &flushed), (2, &image)] {
            let encoded = image.object().encode().unwrap();
            root_object(Uuid::from_u128(db.db.0), through, publisher, image.catalog().unwrap(), &encoded).unwrap()
                .write(store.as_ref(), encoded).await.unwrap();
        }
        let reopened = ParentRoots::cached();
        reopened.read_objects(store).unwrap();
        let other_store = rtdb_unit_store::memory::writer();
        assert!(reopened.read_objects(Arc::clone(&other_store)).is_err());
        let isolated = ParentRoots::cached();
        isolated.read_objects(other_store).unwrap();
        assert!(matches!(isolated.fetch_root(&sealed.reference()).await, RootLookup::Absent));
        for cp in [sealed, &flush] {
            assert!(matches!(reopened.fetch_root(&cp.reference()).await, RootLookup::Found(_)));
            assert_eq!(cp.verify(verifier.as_ref(), &reopened).await.unwrap().reference(), Some(cp.reference()));
        }
        assert!(matches!(reopened.fetch_root(&wrong).await, RootLookup::Absent));
        let mut other = flush.reference();
        other.db.db = logkeeper_contract::DbId(8);
        assert!(matches!(reopened.fetch_root(&other).await, RootLookup::Absent));

        // Keep exactly two entries and touch the older one before a third insert.
        let first = flush.verify(verifier.as_ref(), &reopened).await.unwrap();
        let second = sealed.verify(verifier.as_ref(), &reopened).await.unwrap();
        let mut basis = Vec::new();
        first.basis.put(&mut basis);
        second.basis.put(&mut basis);
        let capacity = 2 * (bytes.len() + 1024) + basis.len();
        let bounded = ParentRoots { cached: Mutex::new(Lru::new(capacity)), ..ParentRoots::cached() };
        bounded.insert(first);
        bounded.insert(second.clone());
        assert!(bounded.remembered(&flush.reference()).is_some());
        let mut third = sealed.clone();
        third.last_masking = Lsn(1);
        bounded.insert(FetchedRoot { basis: RootBasis::Checkpoint(Box::new(third.clone())), ..second });
        assert!(bounded.remembered(&flush.reference()).is_some());
        assert!(bounded.remembered(&sealed.reference()).is_none());
        assert!(bounded.remembered(&third.reference()).is_some());
    }
}
