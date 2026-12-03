//! Retiring superseded root objects, `db/<db>/roots/<through>`, one database at a time: a writer cuts one per flush,
//! and a database's are retired by the event that last changed what protects them, never by a domain-wide pass.
//!
//! - A root object is retired by [`roots::retired`]: never one of the two newest, never one a registered, pinned or
//!   fork-edge root names, never one a fork child's `ForkRoot` is born on, and never the newest at or below the
//!   database's restore floor or any above it.
//! - The events that run it for a database: its `Collect` timer (armed at a park that cut a root), its writer's epoch
//!   trim, a pin it releases, a fork edge of it closing, and the disposal of a fork child born on one of its roots.
//! - It reads only the database's own root objects, registry and lineage manifest, and its fork children's root
//!   objects; a database with no more than the two newest stops at one listing.
//! - The protections are read again just before the deletions, and a read whose root object has gone restarts on the
//!   newest, which is never retired.

use rtdb_index::catalog::{BoundedCatalog, PageCache};
use rtdb_lineage::Digest;
use rtdb_storage::Error as StorageError;
use rtdb_stream_journal::Lsn;

use super::*;
use crate::multi::roots::{self, ColdRoot};

impl DomainStorage {
    /// Retires `db`'s superseded root objects; returns how many it deleted.
    pub async fn retire_root_objects_of(&self, db: Uuid) -> Result<usize> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        retire_root_objects(&self.store, self.object_names(db).await?, cache, db).await
    }
}

/// Retires `db`'s superseded root objects, unless `db` is disposed, whose root objects go with its prefixes; `names` is
/// the key of `db`'s lineage.
pub(crate) async fn retire_root_objects(store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>, db: Uuid) -> Result<usize> {
    let objects = roots::root_objects(store.as_ref(), db).await?;
    if objects.len() <= roots::KEPT_NEWEST {
        return Ok(0);
    }
    let Some((_, ColdRoot::Root(newest))) = objects.last() else { return Ok(0) };
    if super::super::disposed(store.as_ref(), db).await? {
        return Ok(0);
    }
    let catalog = BoundedCatalog::install(root_ref(db, newest.announce.through.0, newest.announce.root), store, names, cache).await?;
    let meta = catalog.fold_meta()?;
    let floor = [
        Some(catalog.fold().read_floor()),
        meta.as_ref().and_then(|meta| meta.oldest_scoped_hold_floor()),
        meta.as_ref().and_then(|meta| meta.oldest_store_hold_floor()),
        meta.as_ref().and_then(|meta| meta.oldest_pin()),
    ].into_iter().flatten().min().unwrap_or(Timestamp::MIN);
    let retired = roots::retired(&objects, &protected_roots(store.as_ref(), db).await?, floor);
    if retired.is_empty() {
        return Ok(0);
    }
    let protected = protected_roots(store.as_ref(), db).await?;
    let mut deleted = 0;
    for (key, root) in objects.iter().filter(|(key, _)| retired.contains(key)) {
        if let ColdRoot::Root(root) = root && protected.contains(&(root.announce.through.0, root.announce.root)) {
            continue;
        }
        delete_missing_ok(store.as_ref(), key).await?;
        deleted += 1;
    }
    Ok(deleted)
}

/// The roots of `db` something still names by announced position and top digest: its registered and pinned roots, the
/// roots its fork edges pin, and the roots its fork children not yet rooted on their own are born on.
async fn protected_roots(store: &dyn ObjectStore, db: Uuid) -> Result<BTreeSet<(u64, Digest)>> {
    let mut protected = BTreeSet::new();
    let mut children = BTreeSet::new();
    if let Some(bytes) = registry(db).read(store).await?.bytes {
        let registry = decode_registry(&bytes)?;
        protected.extend(registry.walked().map(|(through, digest, _)| (*through, *digest)));
        children.extend(registry.pins.iter().map(|pin| pin.child));
    }
    for (child, edge) in super::super::fork_edges(store, db).await? {
        protected.extend(edge.pinned().copied());
        children.extend(Uuid::try_parse(&child).ok());
    }
    for child in children {
        if let Some(ColdRoot::Fork(fork)) = roots::newest_cold(store, child).await?
            && fork.parent == db
        {
            protected.insert((fork.at, fork.root));
        }
    }
    Ok(protected)
}

/// The parent the fork child `inc` was born on, while its birth `ForkRoot` is still stored.
pub(crate) async fn birth_parent(store: &dyn ObjectStore, inc: Uuid) -> Result<Option<Uuid>> {
    let bytes = match store.get(&roots::root_key(inc, Lsn(0))?).await {
        Ok(bytes) => bytes,
        Err(StorageError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(match ColdRoot::decode(&bytes)? {
        ColdRoot::Fork(fork) => Some(fork.parent),
        ColdRoot::Empty { .. } | ColdRoot::Root(_) => None,
    })
}
