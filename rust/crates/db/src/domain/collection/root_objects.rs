//! Retiring superseded root objects, `db/<db>/roots/<through>`: a writer cuts one per flush, and without this they
//! stayed until their database's disposal.
//!
//! - A root object is retired by [`crate::multi::roots::retired`]: never one of the two newest, never one a registered,
//!   pinned or fork-edge root names, never one a fork child's `ForkRoot` is born on, and never the newest at or below
//!   the database's read floor or any above it.
//! - The floor is the newest root's read floor lowered by its scoped holds, Store holds and pins, as its compaction
//!   horizon is, so a fork or restore anywhere in the restorable range finds a root at or below its cut.
//! - The protected roots are read again just before the deletions, so a root a fork edge or registry gains during the
//!   pass survives it.
//! - A read whose root object has gone restarts on the newest, which is never retired.

use rtdb_index::catalog::BoundedCatalog;
use rtdb_lineage::Digest;

use super::*;
use crate::multi::roots::{self, ColdRoot};

impl DomainStorage {
    /// Deletes every root object no rule keeps, in every database not disposed; a disposed one's go with its prefixes.
    pub(crate) async fn retire_root_objects(&self) -> Result<usize> {
        let store = self.store.as_ref();
        let colds = roots::current_colds(store).await?;
        let protected = self.protected_roots(&colds).await?;
        let mut retiring = Vec::new();
        for (db, newest) in &colds {
            let ColdRoot::Root(newest) = newest else { continue };
            if super::super::disposed(store, *db).await? {
                continue;
            }
            let floor = self.root_floor(*db, newest).await?;
            let objects = roots::root_objects(store, *db).await?;
            let none = BTreeSet::new();
            let retired = roots::retired(&objects, protected.get(db).unwrap_or(&none), floor);
            retiring.extend(retired.into_iter().map(|key| {
                let root = objects.iter().find(|(object, _)| *object == key).map(|(_, root)| root.clone());
                (*db, key, root)
            }));
        }
        if retiring.is_empty() {
            return Ok(0);
        }
        let again = self.protected_roots(&roots::current_colds(store).await?).await?;
        let mut deleted = 0;
        for (db, key, root) in retiring {
            let named = match &root {
                Some(ColdRoot::Root(root)) => again.get(&db).is_some_and(|names| names.contains(&(root.announce.through.0, root.announce.root))),
                _ => false,
            };
            if named {
                continue;
            }
            delete_missing_ok(store, &key).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    /// For each database, the roots something still names by announced position and top digest: its registered and
    /// pinned roots, the roots its fork edges pin, and the roots its fork children not yet rooted on their own are born on.
    async fn protected_roots(&self, colds: &[(Uuid, ColdRoot)]) -> Result<BTreeMap<Uuid, BTreeSet<(u64, Digest)>>> {
        let mut protected: BTreeMap<Uuid, BTreeSet<(u64, Digest)>> = BTreeMap::new();
        for (inc, registered) in self.walked_roots().await? {
            protected.entry(inc).or_default().extend(registered.into_iter().map(|(through, digest, _)| (through, digest)));
        }
        for (parent, edges) in super::super::lineage::all_edges(self.store.as_ref()).await? {
            for edge in edges.values() {
                protected.entry(parent).or_default().extend(edge.pinned().copied());
            }
        }
        for (_, root) in colds {
            if let ColdRoot::Fork(fork) = root {
                protected.entry(fork.parent).or_default().insert((fork.at, fork.root));
            }
        }
        Ok(protected)
    }

    /// `db`'s restore floor at its newest root: the read floor, lowered to its oldest scoped hold, Store hold and pin.
    async fn root_floor(&self, db: Uuid, newest: &crate::RootRef) -> Result<Timestamp> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        let catalog = BoundedCatalog::install(root_ref(db, newest.announce.through.0, newest.announce.root), &self.store, cache).await?;
        let meta = catalog.fold_meta()?;
        Ok([
            Some(catalog.fold().read_floor()),
            meta.as_ref().and_then(|meta| meta.oldest_scoped_hold_floor()),
            meta.as_ref().and_then(|meta| meta.oldest_store_hold_floor()),
            meta.as_ref().and_then(|meta| meta.oldest_pin()),
        ].into_iter().flatten().min().unwrap_or(Timestamp::MIN))
    }
}
