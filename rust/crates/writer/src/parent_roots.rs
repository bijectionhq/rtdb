//! Root objects, served to Logkeeper's `Checkpoint::verify` as its `RootFetch` (IDEAL §0.2), which the log client is
//! constructed with.
//!
//! Logkeeper's verifier calls `fetch_root` synchronously, from inside a checkpoint check: a drop's coverage, a fork's or
//! a move's adopted basis, a handover or declared-loss checkpoint, and the basis of every parked head a seal moves.
//! A root is read from the domain's object store, where every root object is kept under its database and position
//! ([`rtdb_fold_persisted::placed_roots::root_key`]): the database's root objects are read newest first until one has the digest asked for.
//! The store is the one the domain's databases write through ([`ParentRoots::read_objects`]); before it is given, and
//! when no root object has the digest, the fetch fails closed.
//! Roots are immutable, so each fetched is cached under its database and digest, as are the root object a fork child's
//! basis names when it opens and any root remembered from a head.
//! A root neither the cache nor the store holds is looked for at the database's current head, by a read on the runtime
//! bounded by `bound`: a park whose root object is not yet written names its root there. A head that has moved past
//! that root, or a read that does not finish in time, fetches nothing.
//! That head read blocks the calling thread while a task on the runtime answers it, so on a current-thread runtime it
//! fetches nothing. A store read runs on a thread of its own through the caller's runtime, bounded by [`STORE_BOUND`];
//! on a current-thread runtime it finishes only when the store needs no I/O driver, as a memory store does.


use rtdb_store::ObjectRead;
use std::{
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

use rtdb_types::store::ObjectKey;
use rtdb_unit_store::ObjectStore;
use logkeeper_contract::{DbRef, Digest32, FetchedRoot, Head, IdentityVerifier, HeadReads, RootFetch, root_digest};
use {rtdb_value::error::Result, rtdb_types::lru::Lru};

use rtdb_fold_persisted::placed_roots::{ColdImage, RootObject};
use tokio::runtime::RuntimeFlavor;
use uuid::Uuid;

/// The log a parent's head is read through, for the pool `DbRef` names, or `None` for a pool this node cannot reach.
pub type ParentLogs = Arc<dyn Fn(&DbRef) -> Option<Arc<dyn HeadReads>> + Send + Sync>;

/// How long a fetch waits on the store's reads of one database's root objects.
pub const STORE_BOUND: Duration = Duration::from_secs(10);

const ROOT_CACHE_BYTES: usize = 64 * 1024 * 1024;

pub struct ParentRoots {
    cached: Mutex<Lru<(DbRef, Digest32), FetchedRoot>>,
    read: Option<Read>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: Mutex<Option<Arc<dyn ObjectStore>>>,
}

struct Read {
    runtime: tokio::runtime::Handle,
    logs: ParentLogs,
    /// The cell CA's verifier, which a head read for its root is checked under.
    verifier: Arc<dyn IdentityVerifier>,
    bound: Duration,
}

impl ParentRoots {
    /// Serves what is remembered, and the root objects of the store [`ParentRoots::read_objects`] gives it.
    pub fn cached() -> Self {
        Self { cached: Mutex::new(Lru::new(ROOT_CACHE_BYTES)), read: None, objects: Mutex::new(None) }
    }

    /// Also reads a root that neither the cache nor the store holds from its database's current head on `runtime`,
    /// checked under `verifier` and waiting at most `bound`.
    pub fn reading(runtime: tokio::runtime::Handle, logs: ParentLogs, verifier: Arc<dyn IdentityVerifier>, bound: Duration) -> Self {
        Self { read: Some(Read { runtime, logs, verifier, bound }), ..Self::cached() }
    }

    /// HeadReads root objects from `store`, the domain's object store as its databases write through it.
    pub fn read_objects(&self, store: Arc<dyn ObjectStore>) {
        *self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(store);
    }

    /// Remembers `head`'s root as `db`'s when `head` is `Cold` and its basis admits its `through` and chain.
    /// Called with the head a fork is created from and the head a database opens on.
    pub fn remember(&self, db: DbRef, head: &Head, verifier: &dyn IdentityVerifier) {
        let Some((digest, root)) = fetched(&db, head, verifier) else { return };
        self.insert(db, digest, root);
    }

    /// Remembers `db`'s root object `image`, read from the store: the root a fork inherits, or the one a fork child's
    /// basis names. Its chain is the one its basis derives ([`rtdb_fold_persisted::placed_roots::basis_chain`]).
    pub fn remember_object(&self, db: DbRef, image: &ColdImage) {
        let root = FetchedRoot {
            bytes: image.root.clone(), db: db.clone(), through: image.through, chain: image.chain(), basis: image.basis.clone(),
        };
        self.insert(db, root_digest(&image.root), root);
    }

    fn insert(&self, parent: DbRef, digest: Digest32, root: FetchedRoot) {
        let mut basis = Vec::new();
        root.basis.put(&mut basis);
        let weight = root.bytes.len().saturating_add(basis.len()).saturating_add(1024);
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert((parent, digest), root, weight);
    }

    /// `db`'s root object whose root bytes digest to `digest`, from the store, on a thread of its own.
    fn stored(&self, db: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
        let store = self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()?;
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let (db, digest) = (db.clone(), *digest);
        let (sent, received) = mpsc::sync_channel(1);
        std::thread::Builder::new().name("rtdb-root-fetch".into()).spawn(move || {
            let found = runtime.block_on(stored(store.as_ref(), &db, &digest));
            let _ = sent.send(found);
        }).ok()?;
        match received.recv_timeout(STORE_BOUND) {
            Ok(Ok(found)) => found,
            Ok(Err(error)) => {
                tracing::warn!(target: "rtdb_writer::parent_roots", code = %error.code, "A root object was not read");
                None
            }
            Err(_) => {
                tracing::warn!(target: "rtdb_writer::parent_roots", "A root object read did not finish in time");
                None
            }
        }
    }

    fn read(&self, parent: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
        let read = self.read.as_ref()?;
        if tokio::runtime::Handle::try_current().is_ok_and(|current| current.runtime_flavor() == RuntimeFlavor::CurrentThread) {
            tracing::warn!(target: "rtdb_writer::parent_roots", "A parent root was missed on a current-thread runtime, which cannot read it");
            return None;
        }
        let log = (read.logs)(parent)?;
        let verifier = Arc::clone(&read.verifier);
        let parent = parent.clone();
        let (sent, received) = mpsc::sync_channel(1);
        read.runtime.spawn(async move {
            let head = log.head(&parent).await.ok().flatten().map(|versioned| versioned.value);
            let root = head.and_then(|head| fetched(&parent, &head, verifier.as_ref()));
            let _ = sent.send(root);
        });
        let (found, root) = received.recv_timeout(read.bound).ok()??;
        (found == *digest).then_some(root)
    }
}

impl RootFetch for ParentRoots {
    fn fetch_root(&self, parent: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        let key = (parent.clone(), *digest);
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(&key) {
            return Some(root.clone());
        }
        let root = self.stored(parent, digest).or_else(|| self.read(parent, digest))?;
        self.insert(key.0, key.1, root.clone());
        Some(root)
    }
}

/// `db`'s root object whose root bytes digest to `digest`, its objects read newest first.
async fn stored(store: &dyn ObjectStore, db: &DbRef, digest: &Digest32) -> Result<Option<FetchedRoot>> {
    let id = Uuid::from_u128(db.db.0);
    let mut keys: Vec<ObjectKey> = store.list(Some(&rtdb_fold_persisted::placed_roots::roots_prefix_key(id)?)).await?.into_iter()
        .map(|object| object.key).collect();
    keys.sort_by(|a, b| b.as_str().cmp(a.as_str()));
    for key in keys {
        let image = match store.read_object(&key, ObjectRead::Whole).await {
            Ok(bytes) => RootObject::decode(&bytes)?.image()?,
            // Collected since the listing.
            Err(rtdb_types::store::Error::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        if root_digest(&image.root) == *digest {
            return Ok(Some(FetchedRoot {
                bytes: image.root.clone(), db: db.clone(), through: image.through, chain: image.chain(), basis: image.basis,
            }));
        }
    }
    Ok(None)
}

fn fetched(parent: &DbRef, head: &Head, verifier: &dyn IdentityVerifier) -> Option<(Digest32, FetchedRoot)> {
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, root, basis }) = head else { return None };
    head.check_basis(parent, verifier, None).ok()?;
    Some((root_digest(root), FetchedRoot { bytes: root.clone(), db: parent.clone(), through: *through, chain: *chain, basis: basis.clone() }))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{CellId, Heads, NoRoots, NodeId, PoolId, RootBasis, Scope};
    use logkeeper_testkit::MemoryLog;

    use super::*;

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() }
    }

    fn parent() -> DbRef {
        rtdb_types::log_address::db_ref(&scope(), Uuid::from_u128(7))
    }

    /// A handle on a fresh register, and the verifier of its keepers' identities.
    fn log() -> (MemoryLog, Arc<dyn IdentityVerifier>) {
        let world = MemoryLog::world(Duration::from_millis(100));
        let verifier: Arc<dyn IdentityVerifier> = world.lock().unwrap().identities();
        (MemoryLog::handle(&world, [1; 32], NodeId(1), scope().cell, scope().pool, Arc::new(NoRoots)), verifier)
    }

    #[tokio::test]
    async fn a_remembered_parent_root_is_fetched_by_its_digest_and_no_other() {
        let (log, verifier) = log();
        let created = log.birth(&parent(), logkeeper_contract::Birth::empty(parent().db, Bytes::from_static(b"root"))).await.unwrap();
        let roots = ParentRoots::cached();
        roots.remember(parent(), &created.value, verifier.as_ref());

        let fetched = roots.fetch_root(&parent(), &root_digest(b"root")).unwrap();
        assert_eq!(fetched.bytes, Bytes::from_static(b"root"));
        assert_eq!(fetched.db, parent());
        assert_eq!(fetched.basis, RootBasis::Empty);
        assert!(roots.fetch_root(&parent(), &root_digest(b"other")).is_none());
    }

    #[test]
    fn parent_root_eviction_uses_byte_weight_and_recency() {
        let roots = ParentRoots { cached: Mutex::new(Lru::new(2060)), ..ParentRoots::cached() };
        for contents in [b"one", b"two"] {
            let root = FetchedRoot {
                bytes: Bytes::from_static(contents), db: parent(), through: logkeeper_contract::Lsn(0),
                chain: Default::default(), basis: RootBasis::Empty,
            };
            roots.insert(parent(), root_digest(contents), root);
        }
        assert!(roots.fetch_root(&parent(), &root_digest(b"one")).is_some());
        let root = FetchedRoot {
            bytes: Bytes::from_static(b"three"), db: parent(), through: logkeeper_contract::Lsn(0),
            chain: Default::default(), basis: RootBasis::Empty,
        };
        roots.insert(parent(), root_digest(b"three"), root);
        assert!(roots.fetch_root(&parent(), &root_digest(b"two")).is_none());
        assert!(roots.fetch_root(&parent(), &root_digest(b"one")).is_some());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missed_root_is_read_from_the_parents_current_head() {
        let (log, verifier) = log();
        let log = Arc::new(log);
        log.birth(&parent(), logkeeper_contract::Birth::empty(parent().db, Bytes::from_static(b"root"))).await.unwrap();
        let reader: Arc<dyn HeadReads> = log.clone();
        let logs: ParentLogs = Arc::new(move |_| Some(reader.clone()));
        let roots = ParentRoots::reading(tokio::runtime::Handle::current(), logs, verifier, Duration::from_secs(5));

        let fetched = tokio::task::spawn_blocking(move || roots.fetch_root(&parent(), &root_digest(b"root"))).await.unwrap();
        assert_eq!(fetched.map(|root| root.bytes), Some(Bytes::from_static(b"root")));
    }

    #[tokio::test]
    async fn a_miss_on_a_current_thread_runtime_fetches_nothing_without_waiting_out_the_bound() {
        let (log, verifier) = log();
        let log = Arc::new(log);
        log.birth(&parent(), logkeeper_contract::Birth::empty(parent().db, Bytes::from_static(b"root"))).await.unwrap();
        let reader: Arc<dyn HeadReads> = log.clone();
        let logs: ParentLogs = Arc::new(move |_| Some(reader.clone()));
        let roots = ParentRoots::reading(tokio::runtime::Handle::current(), logs, verifier, Duration::from_secs(60));

        let started = std::time::Instant::now();
        assert!(roots.fetch_root(&parent(), &root_digest(b"root")).is_none());
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_root_object_in_the_store_is_fetched_by_its_digest_and_none_before_the_store_is_given() {
        let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let image = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        let db = Uuid::from_u128(7);
        rtdb_fold_persisted::placed_roots::root_object(db, logkeeper_contract::Lsn(0)).unwrap()
            .write(store.as_ref(), image.object().encode().unwrap()).await.unwrap();
        let roots = ParentRoots::cached();
        assert!(roots.fetch_root(&parent(), &root_digest(&image.root)).is_none(), "no store, no root");

        roots.read_objects(store);
        let fetched = roots.fetch_root(&parent(), &root_digest(&image.root)).expect("read from the store on a current-thread runtime");
        assert_eq!((fetched.bytes, fetched.db, fetched.through, fetched.chain, fetched.basis),
            (image.root.clone(), parent(), image.through, image.chain(), RootBasis::Empty));
        assert!(roots.fetch_root(&parent(), &root_digest(b"other")).is_none(), "no root object has that digest");
        assert!(roots.fetch_root(&rtdb_types::log_address::db_ref(&scope(), Uuid::from_u128(8)), &root_digest(&image.root)).is_none(),
            "another database's root objects are its own");
    }

    #[test]
    fn a_remembered_root_object_is_fetched_with_the_chain_its_basis_derives() {
        let roots = ParentRoots::cached();
        let image = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        roots.remember_object(parent(), &image);

        let fetched = roots.fetch_root(&parent(), &root_digest(&image.root)).unwrap();
        assert_eq!((fetched.through, fetched.chain, fetched.basis), (image.through, image.chain(), RootBasis::Empty));
    }
}
