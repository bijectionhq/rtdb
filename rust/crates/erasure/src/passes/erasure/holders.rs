//! Who keeps a root from before an erase, for the alert of an erase whose deadline is near.
//!
//! The review asks every root of `current_roots_unbounded`: the roots in the root register, those that open fork edges pin
//! and the birth root a member still reads. This names which of the three keeps a held root. It decides nothing: a holder
//! it misses leaves the erase owed all the same.
//!
//! A history pin, a scoped hold and the restore window are none of them. They hold the history floor and old root
//! objects, and a root object holds no row. The erase rewrites the files below a pin too, so releasing one frees nothing.

use rtdb_unit_store::lineage;

use super::super::collection::current_roots_unbounded;
use super::{images::resolved, retained::{MemberHold, WriterHold}, *};

/// What keeps one root from before an erase.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RootHolder {
    /// The root register keeps it under a newer root, for a live log segment or an upload. A park of the member leaves one
    /// root in the register, so it goes then.
    Registered,
    /// An open fork edge to `child` pins the root. It closes once the birth of `child` is settled.
    ForkEdge { child: String },
    /// The database still reads the root it was born on, which `owner` stores: it has to publish a root of its own.
    Inherited { owner: Uuid },
    /// It is the newest root. The member has to publish one past the erase.
    Newest,
    /// The holders could not be read. `code` is the refusal.
    Unread { code: String },
}

impl Collector {
    /// Who keeps each root of `member` that does not reflect the erase at `position` of `issuer`, or that holds a
    /// dedicated turn from before it. Empty where every kept root is past the erase.
    pub async fn root_holders(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<BTreeSet<RootHolder>> {
        let Some((entry, _)) = self.reviewed(issuer, position).await? else { return Ok(BTreeSet::new()) };
        let closed: BTreeSet<_> = entry.units.iter().copied().map(rtdb_storage_encoding::key_id::KeyId).collect();
        self.retained_holders(member, issuer, position, closed).await
    }

    async fn retained_holders(
        &self, member: Uuid, issuer: Uuid, position: u64, closed: BTreeSet<rtdb_storage_encoding::key_id::KeyId>,
    ) -> Result<BTreeSet<RootHolder>> {
        let store = self.storage.store();
        let disposed = self.storage.disposed(member).await?;
        let kept = current_roots_unbounded(store.as_ref(), member, disposed).await?.cut.live;
        let cache = crate::storage::page_cache(self.storage.options());
        let resolutions = self.resolutions(member, issuer, position).await?;
        let newest = kept.iter().filter(|(owner, ..)| *owner == member).map(|&(_, at, digest)| (at, digest)).max();
        let (held, holders) = self.writer_holders(member, kept, &cache, &resolutions, &closed).await?;
        self.member_holders(member, held, newest, holders).await
    }

    async fn writer_holders(
        &self, member: Uuid, kept: BTreeSet<(Uuid, u64, [u8; 32])>, cache: &Arc<rtdb_fold_persisted::catalog::PageCache>,
        resolutions: &images::Resolutions, closed: &BTreeSet<rtdb_storage_encoding::key_id::KeyId>,
    ) -> Result<(BTreeSet<(u64, [u8; 32])>, BTreeSet<RootHolder>)> {
        let (mut held, mut holders) = (BTreeSet::new(), BTreeSet::new());
        for (owner, at, digest) in kept {
            let turn = self.root_turn(owner, at, digest, cache, resolutions, closed).await?;
            match retained::writer_hold(owner == member, turn) {
                WriterHold::Released => {}
                WriterHold::Local => { held.insert((at, digest)); }
                WriterHold::Inherited => { holders.insert(RootHolder::Inherited { owner }); }
            }
        }
        Ok((held, holders))
    }

    async fn root_turn(
        &self, owner: Uuid, at: u64, digest: [u8; 32], cache: &Arc<rtdb_fold_persisted::catalog::PageCache>,
        resolutions: &images::Resolutions, closed: &BTreeSet<rtdb_storage_encoding::key_id::KeyId>,
    ) -> Result<Option<bool>> {
        let Some(image) = self.root_image(owner, at, digest, cache).await? else { return Ok(None) };
        Ok(resolved(&image, resolutions, closed)?.map(|from| image.reservation_register().holds_turn_from(from)))
    }

    async fn member_holders(
        &self, member: Uuid, held: BTreeSet<(u64, [u8; 32])>, newest: Option<(u64, [u8; 32])>, mut holders: BTreeSet<RootHolder>,
    ) -> Result<BTreeSet<RootHolder>> {
        let store = self.storage.store();
        if held.is_empty() { return Ok(holders); }
        self.fork_holders(member, &held, &mut holders).await?;
        let register = CollectionRecords::new(store.as_ref()).read_root_register(member).await?;
        let registered: BTreeSet<_> = register.iter().flat_map(|register| register.protected()).copied().collect();
        holders.extend(held.iter().filter_map(|&root| held_by_member(root, newest, &registered)));
        Ok(holders)
    }

    async fn fork_holders(
        &self, member: Uuid, held: &BTreeSet<(u64, [u8; 32])>, holders: &mut BTreeSet<RootHolder>,
    ) -> Result<()> {
        let store = self.storage.store();
        for (child, edge) in lineage::lineage(store.as_ref(), member).await?.edges {
            if edge.pinned().any(|root| held.contains(root)) { holders.insert(RootHolder::ForkEdge { child }); }
        }
        Ok(())
    }
}

/// What the member itself still needs `root` for. `None` where only fork edges keep it.
fn held_by_member(
    root: (u64, [u8; 32]), newest: Option<(u64, [u8; 32])>, registered: &BTreeSet<(u64, [u8; 32])>,
) -> Option<RootHolder> {
    match retained::member_hold(Some(root) == newest, registered.contains(&root)) {
        MemberHold::Newest => Some(RootHolder::Newest),
        MemberHold::Registered => Some(RootHolder::Registered),
        MemberHold::Neither => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_resolved_image_without_an_older_turn_clears_the_writer() {
        assert_eq!(retained::writer_hold(false, None), WriterHold::Inherited);
        assert_eq!(retained::writer_hold(true, Some(true)), WriterHold::Local);
        assert_eq!(retained::writer_hold(false, Some(false)), WriterHold::Released);
        assert!(retained::needs_writer(None));
        assert!(retained::needs_writer(Some(true)));
        assert!(!retained::needs_writer(Some(false)));
    }

    #[test]
    fn a_root_below_the_newest_one_is_held_by_the_register_or_by_no_need_of_the_member() {
        let (old, new) = ((4, [1; 32]), (9, [2; 32]));
        let both = BTreeSet::from([old, new]);
        assert_eq!(held_by_member(new, Some(new), &both), Some(RootHolder::Newest));
        assert_eq!(held_by_member(new, Some(new), &BTreeSet::new()), Some(RootHolder::Newest));
        assert_eq!(held_by_member((9, [3; 32]), Some(new), &both), None);
        assert_eq!(held_by_member(old, Some(new), &both), Some(RootHolder::Registered));
        assert_eq!(held_by_member(old, Some(new), &BTreeSet::from([new])), None);
    }
}
