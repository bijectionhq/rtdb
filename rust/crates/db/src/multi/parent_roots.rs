//! A parent database's root objects, served to Logkeeper's proof verifier as its `RootFetch`.
//!
//! Logkeeper's verifier calls `fetch_root` synchronously, from inside a proof check.
//! Roots are immutable, so what a fork child names is cached under its parent and digest: the cache is filled from the
//! checked `Cold` head a fork is created from and the one a database opens on.
//! A root the cache misses is looked for at the parent's current head, by a read on the runtime bounded by `bound`;
//! a parent that has moved past that root, or a read that does not finish in time, fetches nothing.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

use rtdb_stream_journal::log::{
    DbId, DbRef, Digest32, FetchedRoot, Head, IdentityVerifier, Log, RootFetch, root_digest,
};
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
        let Some((digest, root)) = fetched(head, verifier) else { return };
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert((parent, digest), root);
    }

    fn read(&self, parent: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
        let read = self.read.as_ref()?;
        let log = (read.logs)(parent)?;
        let db = DbId(Uuid::from_u128(parent.db.0));
        let (sent, received) = mpsc::sync_channel(1);
        read.runtime.spawn(async move {
            let head = log.head(db).await.ok().map(|versioned| versioned.head);
            let root = head.and_then(|head| fetched(&head, log.verifier()));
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
        self.cached.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).insert(key, root.clone());
        Some(root)
    }
}

fn fetched(head: &Head, verifier: &dyn IdentityVerifier) -> Option<(Digest32, FetchedRoot)> {
    let Head::Cold { root, through, chain, basis, .. } = head else { return None };
    head.check_basis(verifier).ok()?;
    Some((root_digest(root), FetchedRoot { bytes: root.clone(), through: *through, chain: *chain, basis: basis.clone() }))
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
}
