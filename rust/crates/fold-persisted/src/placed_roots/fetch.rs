//! Root objects, served via pure async [`ParentRoots::fetch_root_async`] (`RootFetchOutcome::{Found, Absent, Unavailable}`,
//! no spawned OS thread; Pass E §3.4 / I04-40) and bridged to Logkeeper's synchronous `Checkpoint::verify` [`RootFetch`]
//! trait via cache lookup and an optional host-provided fallback.
//!
//! A root is read from the domain's object store, where every root object is kept under its database and position
//! ([`super::root_key`]): the database's root objects are read newest first until one has the digest asked for.
//! Roots are immutable, so each fetched is cached under its database and digest, as are the root object a fork child's
//! basis names when it opens and any root remembered from a head.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use logkeeper_contract::{DbRef, Digest32, FetchedRoot, Head, HeadReads, IdentityVerifier, RootFetch, root_digest};
use rtdb_blob::key::ObjectKey;
use rtdb_budget::lru::Lru;
use rtdb_store::ObjectRead;
use rtdb_unit_store::ObjectStore;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{ColdImage, RootObject};

/// The log a parent's head is read through, for the pool `DbRef` names, or `None` for a pool this node cannot reach.
pub type ParentLogs = Arc<dyn Fn(&DbRef) -> Option<Arc<dyn HeadReads>> + Send + Sync>;

/// Optional synchronous store/head fallback for hosts calling Logkeeper's synchronous [`RootFetch::fetch_root`].
pub type SyncFetchFallback = Arc<dyn Fn(&DbRef, &Digest32) -> Option<FetchedRoot> + Send + Sync>;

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
    cached: Mutex<Lru<(DbRef, Digest32), FetchedRoot>>,
    read: Option<HeadSource>,
    /// The domain's object store, which root objects are read from once it is given.
    objects: Mutex<Option<Arc<dyn ObjectStore>>>,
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
    pub fn read_objects(&self, store: Arc<dyn ObjectStore>) {
        *self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(store);
    }

    /// The domain's currently attached object store, if any.
    pub fn object_store(&self) -> Option<Arc<dyn ObjectStore>> {
        self.objects.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    /// Remembers `head`'s root as `db`'s when `head` is `Cold` and its basis admits its `through` and chain.
    /// Called with the head a fork is created from and the head a database opens on.
    pub fn remember(&self, db: DbRef, head: &Head, verifier: &dyn IdentityVerifier) {
        let Some((digest, root)) = fetched_cold_head(&db, head, verifier) else { return };
        self.insert(db, digest, root);
    }

    /// Remembers `db`'s root object `image`, read from the store: the root a fork inherits, or the one a fork child's
    /// basis names. Its chain is the one its basis derives ([`super::basis_chain`]).
    pub fn remember_object(&self, db: DbRef, image: &ColdImage) {
        let root = FetchedRoot {
            bytes: image.root.clone(), db: db.clone(), through: image.through, chain: image.chain(), basis: image.basis.clone(),
        };
        self.insert(db, root_digest(&image.root), root);
    }

    /// Fetches `parent`'s root matching `digest` asynchronously without spawning an OS thread,
    /// distinguishing `Found`, `Absent`, and `Unavailable`.
    pub async fn fetch_root_async(&self, parent: &DbRef, digest: &Digest32) -> RootFetchOutcome {
        let key = (parent.clone(), *digest);
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(&key) {
            return RootFetchOutcome::Found(root.clone());
        }
        if let Some(store) = self.object_store() {
            match fetch_from_store(store.as_ref(), parent, digest).await {
                RootFetchOutcome::Found(root) => {
                    self.insert(key.0, key.1, root.clone());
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
                    if let Some((found, root)) = fetched_cold_head(parent, &head.value, read.verifier.as_ref())
                        && found == *digest
                    {
                        self.insert(key.0, key.1, root.clone());
                        return RootFetchOutcome::Found(root);
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    return RootFetchOutcome::Unavailable(Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb/root-fetch-unavailable",
                        format!("A parent head read failed: {error:?}"),
                    ));
                }
            }
        }
        RootFetchOutcome::Absent
    }

    fn insert(&self, parent: DbRef, digest: Digest32, root: FetchedRoot) {
        let mut basis = Vec::new();
        root.basis.put(&mut basis);
        let weight = root.bytes.len().saturating_add(basis.len()).saturating_add(1024);
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert((parent, digest), root, weight);
    }
}

impl RootFetch for ParentRoots {
    fn fetch_root(&self, parent: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        let key = (parent.clone(), *digest);
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get_mut(&key) {
            return Some(root.clone());
        }
        let fallback = self.sync_fallback.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()?;
        let root = fallback(parent, digest)?;
        self.insert(key.0, key.1, root.clone());
        Some(root)
    }
}

/// `db`'s root object whose root bytes digest to `digest`, read asynchronously from `store` newest first.
pub async fn fetch_from_store(store: &dyn ObjectStore, db: &DbRef, digest: &Digest32) -> RootFetchOutcome {
    match stored(store, db, digest).await {
        Ok(Some(root)) => RootFetchOutcome::Found(root),
        Ok(None) => RootFetchOutcome::Absent,
        Err(error) => {
            tracing::warn!(target: "rtdb_fold_persisted::placed_roots::fetch", code = %error.code, "A root object was not read");
            RootFetchOutcome::Unavailable(error)
        }
    }
}

/// `db`'s root object whose root bytes digest to `digest`, its objects read newest first.
async fn stored(store: &dyn ObjectStore, db: &DbRef, digest: &Digest32) -> Result<Option<FetchedRoot>> {
    let id = Uuid::from_u128(db.db.0);
    let mut keys: Vec<ObjectKey> = store.list(Some(&super::roots_prefix_key(id)?)).await?.into_iter()
        .map(|object| object.key).collect();
    keys.sort_by(|a, b| b.as_str().cmp(a.as_str()));
    for key in keys {
        let image = match store.read_object(&key, ObjectRead::Whole).await {
            Ok(bytes) => RootObject::decode(&bytes)?.image()?,
            // Collected since the listing.
            Err(rtdb_blob::error::Error::MissingObject(_)) => continue,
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

/// Extracts and verifies a `Cold` head's root under `verifier`.
pub fn fetched_cold_head(parent: &DbRef, head: &Head, verifier: &dyn IdentityVerifier) -> Option<(Digest32, FetchedRoot)> {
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
        rtdb_log::log_address::db_ref(&scope(), Uuid::from_u128(7))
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

    #[tokio::test]
    async fn async_fetch_reads_store_and_head_without_spawning_threads() {
        let (log, verifier) = log();
        let log = Arc::new(log);
        log.birth(&parent(), logkeeper_contract::Birth::empty(parent().db, Bytes::from_static(b"head-root"))).await.unwrap();
        let reader: Arc<dyn HeadReads> = log.clone();
        let logs: ParentLogs = Arc::new(move |_| Some(reader.clone()));
        let roots = ParentRoots::reading(logs, verifier);

        assert!(matches!(roots.fetch_root_async(&parent(), &root_digest(b"missing")).await, RootFetchOutcome::Absent));
        match roots.fetch_root_async(&parent(), &root_digest(b"head-root")).await {
            RootFetchOutcome::Found(root) => assert_eq!(root.bytes, Bytes::from_static(b"head-root")),
            other => panic!("expected Found from head, got {other:?}"),
        }

        let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let image = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        let db = Uuid::from_u128(7);
        super::super::root_object(db, logkeeper_contract::Lsn(0)).unwrap()
            .write(store.as_ref(), image.object().encode().unwrap()).await.unwrap();
        roots.read_objects(store);
        match roots.fetch_root_async(&parent(), &root_digest(&image.root)).await {
            RootFetchOutcome::Found(root) => assert_eq!(root.bytes, image.root),
            other => panic!("expected Found from object store, got {other:?}"),
        }
        assert!(matches!(
            roots.fetch_root_async(&rtdb_log::log_address::db_ref(&scope(), Uuid::from_u128(8)), &root_digest(&image.root)).await,
            RootFetchOutcome::Absent,
        ));
    }

    #[test]
    fn a_remembered_root_object_is_fetched_with_the_chain_its_basis_derives() {
        let roots = ParentRoots::cached();
        let image = ColdImage::empty(crate::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        roots.remember_object(parent(), &image);

        let fetched = roots.fetch_root(&parent(), &root_digest(&image.root)).unwrap();
        assert_eq!((fetched.through, fetched.chain, fetched.basis), (image.through, image.chain(), RootBasis::Empty));
    }
}
