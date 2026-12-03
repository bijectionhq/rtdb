//! A parent database's root objects, served to Logkeeper's proof verifier as its `RootFetch`.
//!
//! Logkeeper's verifier calls `fetch_root` synchronously, from inside a proof check.
//! Roots are immutable, so what a fork child names is cached under its parent and digest: the cache is filled with the
//! parent root a fork is cut at when the fork is created, and with the one a fork child's basis names when it opens.
//! A root the cache misses is looked for at the parent's current head, by a read on the runtime bounded by `bound`;
//! a parent that has moved past that root, or a read that does not finish in time, fetches nothing.
//! That read blocks the calling thread while a task on the runtime answers it, so a verifier that may miss calls
//! `fetch_root` from `spawn_blocking` on a multi-thread runtime, or from a thread outside any runtime: on a
//! current-thread runtime the task could not run until the caller gave its thread back, and the miss fetches nothing.

use bytes::Bytes;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

use rtdb_stream_journal::log::{
    DbId, DbRef, Digest32, FetchedRoot, Head, IdentityVerifier, Log, RootFetch, RootPrev, root_digest,
};
use tokio::runtime::RuntimeFlavor;
use uuid::Uuid;

/// The `Log` a parent's head is read through, for the pool `DbRef` names, or `None` for a pool this node cannot reach.
pub type ParentLogs = Arc<dyn Fn(&DbRef) -> Option<Arc<dyn Log>> + Send + Sync>;

pub struct ParentRoots {
    cached: Mutex<HashMap<(DbRef, Digest32), FetchedRoot>>,
    read: Option<Read>,
}

struct Read {
    runtime: tokio::runtime::Handle,
    logs: ParentLogs,
    bound: Duration,
}

impl ParentRoots {
    /// Serves only what is remembered.
    pub fn cached() -> Self {
        Self { cached: Mutex::new(HashMap::new()), read: None }
    }

    /// Also reads a missed root from the parent's current head on `runtime`, waiting at most `bound`.
    pub fn reading(runtime: tokio::runtime::Handle, logs: ParentLogs, bound: Duration) -> Self {
        Self { cached: Mutex::new(HashMap::new()), read: Some(Read { runtime, logs, bound }) }
    }

    /// Remembers `head`'s root as `parent`'s when `head` is `Cold` and its basis admits its `through` and chain.
    /// Called with the head a fork is created from and the head a database opens on.
    pub fn remember(&self, parent: DbRef, head: &Head, verifier: &dyn IdentityVerifier) {
        let Some((digest, root)) = fetched(&parent, head, verifier) else { return };
        self.insert(parent, digest, root);
    }

    /// Remembers `bytes` as the root of `parent` that `prev` names, when they are the bytes it names by digest.
    /// `prev` comes from a basis its caller's reader checked: the parent root a fork is cut at, or the one a fork
    /// child's head names.
    pub fn remember_root(&self, parent: DbRef, prev: &RootPrev, bytes: Bytes) {
        if root_digest(&bytes) != prev.root {
            return;
        }
        let root = FetchedRoot { bytes, db: parent.clone(), through: prev.through, chain: prev.chain, basis: prev.basis.clone() };
        self.insert(parent, prev.root, root);
    }

    fn insert(&self, parent: DbRef, digest: Digest32, root: FetchedRoot) {
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert((parent, digest), root);
    }

    fn read(&self, parent: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
        let read = self.read.as_ref()?;
        if tokio::runtime::Handle::try_current().is_ok_and(|current| current.runtime_flavor() == RuntimeFlavor::CurrentThread) {
            tracing::warn!(target: "rtdb_db::parent_roots", "A parent root was missed on a current-thread runtime, which cannot read it");
            return None;
        }
        let log = (read.logs)(parent)?;
        let parent = parent.clone();
        let db = DbId(Uuid::from_u128(parent.db.0));
        let (sent, received) = mpsc::sync_channel(1);
        read.runtime.spawn(async move {
            let head = log.head(db).await.ok().map(|versioned| versioned.head);
            let root = head.and_then(|head| fetched(&parent, &head, log.verifier()));
            let _ = sent.send(root);
        });
        let (found, root) = received.recv_timeout(read.bound).ok()??;
        (found == *digest).then_some(root)
    }
}

impl RootFetch for ParentRoots {
    fn fetch_root(&self, parent: &DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        let key = (parent.clone(), *digest);
        if let Some(root) = self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get(&key) {
            return Some(root.clone());
        }
        let root = self.read(parent, digest)?;
        self.insert(key.0, key.1, root.clone());
        Some(root)
    }
}

fn fetched(parent: &DbRef, head: &Head, verifier: &dyn IdentityVerifier) -> Option<(Digest32, FetchedRoot)> {
    let Head::Cold { root, through, chain, basis, .. } = head else { return None };
    head.check_basis(verifier).ok()?;
    Some((root_digest(root), FetchedRoot { bytes: root.clone(), db: parent.clone(), through: *through, chain: *chain, basis: basis.clone() }))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_stream_journal::log::{CellId, PoolId, RootBasis, WriterKey, db_ref, memory::MemoryLog};

    use super::*;

    fn parent() -> DbRef {
        db_ref(CellId::new("cell").unwrap(), PoolId::new("pool").unwrap(), DbId(Uuid::from_u128(7)))
    }

    #[tokio::test]
    async fn a_remembered_parent_root_is_fetched_by_its_digest_and_no_other() {
        let log = MemoryLog::default().as_writer(WriterKey([1; 32]));
        let created = log.create(DbId(Uuid::from_u128(7)), Bytes::from_static(b"root")).await.unwrap();
        let roots = ParentRoots::cached();
        roots.remember(parent(), &created.head, log.verifier());

        let fetched = roots.fetch_root(&parent(), &root_digest(b"root")).unwrap();
        assert_eq!(fetched.bytes, Bytes::from_static(b"root"));
        assert_eq!(fetched.db, parent());
        assert_eq!(fetched.basis, RootBasis::Empty);
        assert!(roots.fetch_root(&parent(), &root_digest(b"other")).is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missed_root_is_read_from_the_parents_current_head() {
        let log = Arc::new(MemoryLog::default().as_writer(WriterKey([1; 32])));
        log.create(DbId(Uuid::from_u128(7)), Bytes::from_static(b"root")).await.unwrap();
        let reader: Arc<dyn Log> = log.clone();
        let logs: ParentLogs = Arc::new(move |_| Some(reader.clone()));
        let roots = ParentRoots::reading(tokio::runtime::Handle::current(), logs, Duration::from_secs(5));

        let fetched = tokio::task::spawn_blocking(move || roots.fetch_root(&parent(), &root_digest(b"root"))).await.unwrap();
        assert_eq!(fetched.map(|root| root.bytes), Some(Bytes::from_static(b"root")));
    }

    #[tokio::test]
    async fn a_miss_on_a_current_thread_runtime_fetches_nothing_without_waiting_out_the_bound() {
        let log = Arc::new(MemoryLog::default().as_writer(WriterKey([1; 32])));
        log.create(DbId(Uuid::from_u128(7)), Bytes::from_static(b"root")).await.unwrap();
        let reader: Arc<dyn Log> = log.clone();
        let logs: ParentLogs = Arc::new(move |_| Some(reader.clone()));
        let roots = ParentRoots::reading(tokio::runtime::Handle::current(), logs, Duration::from_secs(60));

        let started = std::time::Instant::now();
        assert!(roots.fetch_root(&parent(), &root_digest(b"root")).is_none());
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_remembered_root_is_fetched_only_when_its_bytes_are_the_ones_its_basis_names() {
        let roots = ParentRoots::cached();
        let prev = RootPrev {
            root: root_digest(b"root"), through: rtdb_stream_journal::Lsn(4), chain: [2; 32], basis: RootBasis::Empty, leaves: Vec::new(),
        };
        roots.remember_root(parent(), &prev, Bytes::from_static(b"other"));
        assert!(roots.fetch_root(&parent(), &prev.root).is_none());

        roots.remember_root(parent(), &prev, Bytes::from_static(b"root"));
        let fetched = roots.fetch_root(&parent(), &prev.root).unwrap();
        assert_eq!((fetched.through, fetched.chain), (prev.through, prev.chain));
    }
}
