//! The stored objects of one database's index: what a listing knows of them, what a head names, and how one is deleted.

use std::collections::BTreeSet;

use futures::{StreamExt, TryStreamExt};
use rtdb_cow_tree::cow_page::{PageDigest, RootRef};
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_store::register::Tag;
use rtdb_value::{error::Result, object::PhysicalObjectName};
use uuid::Uuid;

use super::{DeadlinePages, REMOVABLE, RowDeadlineIndex};

#[path = "stored_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored_step;
use stored_step::{self as step, Deletion};

pub(crate) const LIST_PAGE: usize = 1_000;
/// A round ends its listing once it holds this many objects.
pub(crate) const ROUND: usize = 8_192;
pub(crate) const CONCURRENT: usize = 32;
/// What one listed object costs in memory.
pub(crate) const LISTED_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stored {
    Page(PhysicalObjectName),
    Root([u8; 32]),
}

/// Roots and the pages below them. A page never changes, so what a root names never does.
#[derive(Default)]
pub(crate) struct Named {
    pub(crate) roots: BTreeSet<[u8; 32]>,
    pub(crate) pages: BTreeSet<PhysicalObjectName>,
}

impl Named {
    pub(crate) fn names(&self, object: Stored) -> bool {
        match object {
            Stored::Page(page) => self.pages.contains(&page),
            Stored::Root(root) => self.roots.contains(&root),
        }
    }
}

impl RowDeadlineIndex<'_> {
    /// The pages below `roots` that `closed` does not hold.
    pub(crate) async fn pages_of(
        &self, roots: impl IntoIterator<Item = [u8; 32]>, closed: &BTreeSet<PhysicalObjectName>,
    ) -> Result<BTreeSet<PhysicalObjectName>> {
        let roots: Vec<_> = roots.into_iter().map(PageDigest).collect();
        let references: Vec<RootRef> = futures::stream::iter(roots).map(|root| self.pages.root_at(root))
            .buffer_unordered(CONCURRENT).try_collect().await?;
        rtdb_cow_tree::unclosed_pages(&self.pages, references, closed).await
    }

    /// All that a head with these roots names, its checkpoints too.
    pub(crate) async fn named_by(&self, live: RowDeadlineRoots, retained: Option<[u8; 32]>) -> Result<Named> {
        let mut roots = self.interest_cut_roots(live).await?;
        roots.extend(self.interest_cut_roots(RowDeadlineRoots { slots: retained, fired: None }).await?);
        roots.extend([live.slots, live.fired, retained].into_iter().flatten());
        let pages = self.pages_of(roots.iter().copied(), &BTreeSet::new()).await?;
        Ok(Named { roots, pages })
    }

    /// Deletes each of `objects` that `keeps` does not keep, at the write it was listed at. Answers the keys of the roots that do
    /// not open.
    pub(crate) async fn delete_stored(
        &self, objects: Vec<(Stored, Tag)>, keeps: &(impl Fn(Stored) -> bool + Sync),
    ) -> Result<BTreeSet<String>> {
        futures::stream::iter(objects)
            .map(|(object, tag)| async move { self.delete_unkept(object, tag, keeps).await })
            .buffer_unordered(CONCURRENT)
            .try_filter_map(|damaged| std::future::ready(Ok(damaged)))
            .try_collect().await
    }

    /// A root stays while its page is kept: a later transition can shrink a tree back to exactly that root, and then finds it
    /// stored. A root that does not open says of no page whether it is kept, so it stays, and it names no row.
    async fn delete_unkept(&self, object: Stored, tag: Tag, keeps: &(impl Fn(Stored) -> bool + Sync)) -> Result<Option<String>> {
        let Some(object) = step::candidate(keeps(object), object) else { return Ok(None) };
        if let Stored::Root(root) = object {
            match self.inspect_root(root, keeps).await? {
                Deletion::Keep => return Ok(None),
                Deletion::Damaged(key) => return Ok(Some(key)),
                Deletion::Remove => {}
            }
        }
        self.pages.objects.delete_tagged(&REMOVABLE.removable_tag(&tag)?).await?;
        Ok(None)
    }

    async fn inspect_root(&self, root: [u8; 32], keeps: &(impl Fn(Stored) -> bool + Sync)) -> Result<Deletion<String>> {
        let key = self.pages.key(PageDigest(root), "roots");
        let Some((bytes, _)) = self.pages.objects.get_tagged(&key).await? else { return Ok(Deletion::Keep) };
        // A secret that does not answer ends the deletes here, so what fails below is the root itself.
        let keys = self.pages.subkeys().await?;
        let decoded = keys.open(&self.pages.root_place(), bytes).and_then(|root| RootRef::decode(&root));
        let kept = decoded.ok().map(|root| keeps(Stored::Page(root.address)));
        Ok(step::root_answer(kept, key))
    }
}

impl DeadlinePages<'_> {
    /// The page or root that `key` stores. `None` for the secret and for every other name.
    pub(crate) fn stored(&self, key: &str) -> Option<Stored> {
        let name = key.strip_prefix(&self.prefix)?.strip_prefix('/')?;
        let (stored, written) = match name.strip_prefix("pages/") {
            Some(page) => {
                let page = page_name(page)?;
                (Stored::Page(page), self.page_key(page))
            }
            None => {
                let (_, digest) = name.split_once("/roots/")?;
                let root = root_digest(digest)?;
                (Stored::Root(root), self.key(PageDigest(root), "roots"))
            }
        };
        step::canonical(written == key, stored)
    }
}

fn page_name(page: &str) -> Option<PhysicalObjectName> {
    let (allocation, sequence) = page.split_once('/')?;
    Some(PhysicalObjectName {
        database_id: Uuid::parse_str(allocation).ok()?,
        sequence: u64::from_str_radix(sequence, 16).ok()?,
    })
}

fn root_digest(hex: &str) -> Option<[u8; 32]> {
    let mut digest = [0; 32];
    if !step::digest_shape(hex.len(), hex.is_ascii()) { return None; }
    for (byte, pair) in digest.iter_mut().zip(hex.as_bytes().chunks_exact(2)) {
        let &[high, low] = pair else { return None };
        *byte = step::hex_pair(high, low)?;
    }
    Some(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::Db;
    use crate::DeadlineStore;

    #[test]
    fn only_a_page_and_a_root_are_named_by_their_keys() {
        let objects = DeadlineStore::in_memory();
        let memory: Arc<MemoryBudget> = MemoryBudget::new(1 << 24);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let page = PhysicalObjectName { database_id: Uuid::from_u128(7), sequence: 300 };
        assert_eq!(index.pages.stored(&index.pages.page_key(page)), Some(Stored::Page(page)));
        let root = index.pages.key(PageDigest([0xab; 32]), "roots");
        assert_eq!(index.pages.stored(&root), Some(Stored::Root([0xab; 32])));
        assert!(index.pages.stored(&index.pages.secret_key()).is_none());
        for other in ["pages/x/1", "00/roots/ab", "pages/00000000000000000000000000000007/12C"] {
            assert!(index.pages.stored(&format!("{}/{other}", index.pages.prefix)).is_none(), "{other}");
        }
    }
}
