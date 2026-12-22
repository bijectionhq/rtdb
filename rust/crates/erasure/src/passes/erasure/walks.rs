//! What a pass proves of the roots each database has published and will publish, and how that judges a database that
//! joined the erase's scope while the pass ran.
//!
//! A family can fork at any rate, so a pass cannot wait for a scope that holds still. It proves each walked database
//! once, for all its later roots. A fork born on a proven root needs no walk, and its own later roots are proven with it.
//! A fork the proof does not reach makes the next pass walk it. Forks are judged when a pass starts and when it closes, so
//! the parent of such a fork was itself one a pass earlier: each further repeat needs a chain of forks one longer
//! (Lean `RTDB.Erase.ForkScope.repeats_need_a_deeper_fork`).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{catalog::{BoundedCatalog, root_ref}, durable_roots::{self, ColdRoot}, history::StagingPageReader};
use rtdb_lineage::lineage::{self, Birth};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Lsn, error::Result, unit_digest::UnitDigest};
use uuid::Uuid;

use super::{images, joins::{ListedRoot, OpenedRoot, collect, starts_clean}, plan::{ErasePlan, Erased, Member}};
use crate::{ErasureStorage, passes::{collection::current_roots_unbounded, collector::Collector}, progress::{EraseProgress, EraseProgressRecords, Walk}};

/// The published root a database was born on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Source {
    owner: Uuid,
    at: u64,
    /// Unread once the birth object is gone or not yet written.
    digest: Option<[u8; 32]>,
}

impl Source {
    /// The root whose catalog `child` was born reading, or that its own was projected from. `None` where nothing
    /// records one, as before the manifest names a parent.
    async fn of(store: &UnitStore, child: Uuid) -> Result<Option<Self>> {
        let Some(parent) = lineage::lineage(store, child).await?.born_of else { return Ok(None) };
        let birth = durable_roots::birth_object(store, child).await?.map(|image| image.decode()).transpose()?;
        Ok(match birth {
            Some(ColdRoot::Fork(fork)) if fork.filtered.is_some() => {
                Some(Self { owner: fork.parent, at: fork.at, digest: Some(fork.root) })
            }
            Some(ColdRoot::Fork(fork)) => {
                Some(Self { owner: fork.catalog_owner(), at: fork.at, digest: Some(fork.catalog_root().digest) })
            }
            Some(_) => None,
            None => match parent.birth {
                Birth::Fork { at, as_of: None } => Some(Self { owner: parent.database, at, digest: None }),
                _ => None,
            },
        })
    }

    fn clean(&self, walks: &BTreeMap<Uuid, Walk>) -> bool {
        let walk = walks.get(&self.owner);
        let held = self.digest.zip(walk).is_some_and(|(digest, walk)| walk.held.contains(&(self.at, digest)));
        starts_clean(walk.is_some(), walk.and_then(|walk| walk.newest), held, self.at)
    }
}

/// Databases of a scope no pass has walked, judged by the roots they were born on.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::passes) struct Joins {
    /// Born on a root the pass proved, so nothing they hold or will publish is covered.
    pub(in crate::passes) clean: BTreeSet<Uuid>,
    /// Those a pass has to walk.
    pub(in crate::passes) unproven: BTreeSet<Uuid>,
}

impl Joins {
    /// Reads the scope again and judges every database that joined it. One that left it settled its disposal.
    pub(in crate::passes) async fn since(
        storage: &ErasureStorage, issuer: Uuid, scope: &[Uuid], walks: &BTreeMap<Uuid, Walk>,
    ) -> Result<Self> {
        let read: BTreeSet<Uuid> = scope.iter().copied().collect();
        let now = ErasePlan::over(storage).scope(issuer).await?;
        Self::of(storage.store().as_ref(), now.into_iter().filter(|database| !read.contains(database)), walks).await
    }

    /// Judges the databases of `scope` that no pass has proved anything of.
    pub(super) async fn unwalked(store: &UnitStore, scope: &[Uuid], walks: &BTreeMap<Uuid, Walk>) -> Result<Self> {
        // Before the first walk nothing is proven, so no birth needs reading.
        if walks.is_empty() { return Ok(Self::default()); }
        Self::of(store, scope.iter().copied().filter(|database| !walks.contains_key(database)), walks).await
    }

    async fn of(store: &UnitStore, databases: impl Iterator<Item = Uuid>, walks: &BTreeMap<Uuid, Walk>) -> Result<Self> {
        let mut joined = BTreeMap::new();
        for database in databases {
            joined.insert(database, Source::of(store, database).await?);
        }
        Ok(Self::judge(joined, walks))
    }

    /// A database born clean proves its own roots, so its forks are judged after it.
    fn judge(mut joined: BTreeMap<Uuid, Option<Source>>, walks: &BTreeMap<Uuid, Walk>) -> Self {
        let mut walks = walks.clone();
        let mut clean = BTreeSet::new();
        loop {
            let proven: Vec<Uuid> = joined.iter()
                .filter(|(_, source)| source.is_some_and(|source| source.clean(&walks)))
                .map(|(database, _)| *database).collect();
            if proven.is_empty() { break; }
            for database in proven {
                joined.remove(&database);
                walks.insert(database, Walk::default());
                clean.insert(database);
            }
        }
        Self { clean, unproven: joined.into_keys().collect() }
    }
}

impl Collector {
    /// Proves and records the roots of each database in `reached` that `walks` does not hold yet. Call it once the walk's
    /// audit passed: a root listed now was retained through the walk or is newer than the one the walk opened.
    pub(super) async fn record_walks(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, members: &[Member], reached: &BTreeSet<Uuid>,
        walks: &mut BTreeMap<Uuid, Walk>,
    ) -> Result<()> {
        for member in members.iter().filter(|member| reached.contains(&member.database)) {
            if walks.contains_key(&member.database) { continue; }
            let Some(walk) = self.walk(erased, member).await? else { continue };
            self.record_walk(progress, erased, member.database, &walk).await?;
            walks.insert(member.database, walk);
        }
        Ok(())
    }

    /// Records each database of `joins` that was born clean as proven, for this pass and every later one.
    pub(super) async fn record_joins(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, joins: &Joins, walks: &mut BTreeMap<Uuid, Walk>,
    ) -> Result<()> {
        for &database in &joins.clean {
            self.record_walk(progress, erased, database, &Walk::default()).await?;
            walks.insert(database, Walk::default());
        }
        Ok(())
    }

    async fn record_walk(
        &self, progress: &EraseProgressRecords<'_>, erased: &Erased<'_>, database: Uuid, walk: &Walk,
    ) -> Result<()> {
        progress.write(erased.issuer, erased.position, &EraseProgress::Walked {
            db: *database.as_bytes(), newest: walk.newest, held: walk.held.clone(),
        }).await
    }

    /// What the walk of `member` proves, or `None` while its history has not resolved the erase: until then it can still
    /// publish a root that holds what the erase covers.
    async fn walk(&self, erased: &Erased<'_>, member: &Member) -> Result<Option<Walk>> {
        let closed: BTreeSet<UnitDigest> = erased.closed_units.iter().copied().map(UnitDigest).collect();
        let resolutions = self.resolutions(member.database, erased.issuer, erased.position).await?;
        let opened = OpenedRoot {
            at: member.through.0, digest: member.root_digest(), published: member.published,
            resolved: !member.owing && self.resolves(&member.catalog, &resolutions, &closed).await?,
        };
        if !opened.resolved || !opened.published { return Ok(collect(&opened, &[]).map(Walk::from)); }

        let store = self.storage.store();
        let database = member.database;
        // A root whose object does not open is not settled, so it proves nothing for the erase.
        let settled: BTreeSet<_> = durable_roots::root_objects(store, database).await?.into_iter().filter_map(|(_, root)| match root.ok()? {
            ColdRoot::Root(root) if root.owed.is_empty() => Some((root.root_publish.through.0, root.root_publish.root)),
            _ => None,
        }).collect();
        let retained = current_roots_unbounded(store, database, self.storage.disposed(database).await?).await?;
        let names = self.storage.object_names(database).await?;
        let cache = crate::storage::page_cache(self.storage.options());
        let mut listed = Vec::new();
        for (owner, at, digest) in retained.cut.live {
            let mut root = ListedRoot { at, digest, own: owner == database, settled: settled.contains(&(at, digest)), resolved: false };
            if (at, digest) != (opened.at, opened.digest) && root.is_readable(opened.at) {
                let catalog = BoundedCatalog::install(
                    root_ref(owner, Lsn(at), digest), store.clone(), names.clone(), std::sync::Arc::clone(&cache), self.storage.head_codec(),
                ).await?;
                root.resolved = self.resolves(&catalog, &resolutions, &closed).await?;
            }
            listed.push(root);
        }
        Ok(collect(&opened, &listed).map(Walk::from))
    }

    /// Whether the image `catalog` names has resolved the erase, carries no inline row of its units and stages none.
    async fn resolves(&self, catalog: &BoundedCatalog, resolutions: &images::Resolutions, closed: &BTreeSet<UnitDigest>) -> Result<bool> {
        let Some(image) = self.storage.open_head(catalog)? else { return Ok(false) };
        if images::resolved(&image, resolutions, closed)?.is_none() { return Ok(false); }
        if closed.is_empty() { return Ok(true); }
        let reader = StagingPageReader::new(self.storage.store().as_ref());
        Ok(!catalog.staging_image()?.carries_units(&reader, &self.storage.options().memory, closed).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);

    fn born(owner: Uuid, at: u64, digest: u8) -> Option<Source> { Some(Source { owner, at, digest: Some([digest; 32]) }) }

    fn walked() -> BTreeMap<Uuid, Walk> {
        BTreeMap::from([(PARENT, Walk { newest: Some(9), held: BTreeSet::from([(9, [9; 32]), (4, [4; 32])]) })])
    }

    #[test]
    fn a_fork_of_a_proven_root_joins_with_every_fork_below_it() {
        for (at, digest) in [(9, 9), (4, 4), (12, 1)] {
            let joined = BTreeMap::from([(CHILD, born(PARENT, at, digest)), (GRANDCHILD, born(CHILD, 1, 7))]);
            assert_eq!(Joins::judge(joined, &walked()), Joins { clean: BTreeSet::from([CHILD, GRANDCHILD]), unproven: BTreeSet::new() });
        }
    }

    #[test]
    fn a_fork_of_a_root_released_before_the_walk_waits_with_every_fork_below_it() {
        let joined = BTreeMap::from([(CHILD, born(PARENT, 6, 6)), (GRANDCHILD, born(CHILD, 11, 7))]);
        assert_eq!(Joins::judge(joined, &walked()), Joins { clean: BTreeSet::new(), unproven: BTreeSet::from([CHILD, GRANDCHILD]) });
    }

    #[test]
    fn a_birth_without_a_readable_source_is_never_proven() {
        assert_eq!(Joins::judge(BTreeMap::from([(CHILD, None)]), &walked()).unproven, BTreeSet::from([CHILD]));
        let unread = Some(Source { owner: PARENT, at: 9, digest: None });
        assert_eq!(Joins::judge(BTreeMap::from([(CHILD, unread)]), &walked()).unproven, BTreeSet::from([CHILD]));
    }
}
