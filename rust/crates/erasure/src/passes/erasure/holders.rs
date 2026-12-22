//! Who keeps a root that an erase waits for, so that the late alert tells an operator what to release.
//!
//! Collection keeps a superseded root for one of the reasons `rtdb_reclaim::rank_root_objects` ranks. This names each
//! holder behind them. It decides nothing: a holder it misses leaves the erase owed all the same.

use rtdb_fold_persisted::history::DbHead;
use rtdb_lineage::lineage;
use rtdb_value::coord::Version;

use super::super::collection::current_roots_unbounded;
use super::{images::resolved, *};

/// One holder of a root from before an erase.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RootHolder {
    /// The history pin `name`, which holds until it is released or its `expires` is past by keeper time.
    Pin { name: String, expires: Timestamp },
    /// The scoped hold `id`, which holds until it is released or its `expires` is past by keeper time.
    ScopedHold { id: Uuid, expires: Timestamp },
    /// An open fork edge to `child` pins the root. It closes when the fork settles, aborts or ends.
    ForkEdge { child: String },
    /// `child` was born on the root and still reads it: it has to publish a root of its own, or to end.
    ForkBirth { child: Uuid },
    /// The database still reads the root it was born on, which `owner` stores: it has to publish a root of its own.
    Inherited { owner: Uuid },
    /// A restore to a point the root serves is still allowed: the window every restore can reach back is `micros` long.
    RestoreWindow { micros: u64 },
    /// It is the newest root. No release helps: the member has to publish one past the erase.
    Newest,
    /// The holders could not be read. `code` is the refusal.
    Unread { code: String },
}

/// The holders of `newest` that keep every root up to the first one at `next`, the kept root after the held one.
///
/// Each of them reads the greatest root at or below its own point, so it keeps the held root exactly while that point is
/// below the next one.
fn below(newest: &DbHead, next: (Version, Timestamp), witnessed: Timestamp) -> BTreeSet<RootHolder> {
    let (version, time) = next;
    let pins = newest.live_pins(Some(witnessed))
        .filter(|(_, pin)| pin.time < time || pin.after.is_some_and(|after| after < version.0))
        .map(|(name, pin)| RootHolder::Pin { name: name.clone(), expires: pin.expires });
    let holds = newest.live_scoped_holds(Some(witnessed)).filter(|(_, floor, _)| *floor < time)
        .map(|(id, _, expires)| RootHolder::ScopedHold { id: Uuid::from_bytes(id), expires });
    let window = u64::try_from(newest.readable_window().as_micros()).unwrap_or(u64::MAX);
    let restorable = (newest.head().system_time.0.saturating_sub_unsigned(window) < time.0)
        .then_some(RootHolder::RestoreWindow { micros: window });
    pins.chain(holds).chain(restorable).collect()
}

impl Collector {
    /// Who keeps each root of `member` that does not reflect the erase at `position` of `issuer`, or that holds a
    /// dedicated turn from before it. Empty where every kept root is past the erase, or where a superseded one waits only
    /// for collection or for a reaction whose wake is not consumed.
    pub async fn root_holders(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<BTreeSet<RootHolder>> {
        let store = self.storage.store();
        let Some((entry, _)) = self.reviewed(issuer, position).await? else { return Ok(BTreeSet::new()) };
        let closed: BTreeSet<_> = entry.units.iter().copied().map(rtdb_value::unit_digest::UnitDigest).collect();
        let witnessed = self.time.witness_scope().await?.lower();
        let disposed = self.storage.disposed(member).await?;
        let kept = current_roots_unbounded(store.as_ref(), member, disposed).await?.cut.live;
        let cache = crate::storage::page_cache(self.storage.options());
        let resolutions = self.resolutions(member, issuer, position).await?;
        let (mut own, mut held, mut holders) = (BTreeMap::new(), BTreeSet::new(), BTreeSet::new());
        for (owner, at, digest) in kept {
            let image = self.root_image(owner, at, digest, &cache).await?;
            let clean = image.as_ref().map(|image| Ok::<_, Anomaly>(resolved(image, &resolutions, &closed)?
                .is_some_and(|from| !image.reservation_register().holds_turn_from(from)))).transpose()?.unwrap_or(false);
            if owner != member {
                if !clean { holders.insert(RootHolder::Inherited { owner }); }
                continue;
            }
            if !clean { held.insert((at, digest)); }
            if let Some(image) = image { own.insert((at, digest), image); }
        }
        if held.is_empty() { return Ok(holders); }
        for (child, edge) in lineage::lineage(store.as_ref(), member).await?.edges {
            if edge.pinned().any(|root| held.contains(root)) { holders.insert(RootHolder::ForkEdge { child }); }
        }
        for (child, root) in lineage::birth_root_references(store.as_ref(), member).await?.into_value() {
            if held.contains(&root) { holders.insert(RootHolder::ForkBirth { child }); }
        }
        let newest = own.last_key_value();
        for root in &held {
            use std::ops::Bound::{Excluded, Unbounded};
            match own.range((Excluded(root), Unbounded)).next() {
                Some((_, next)) => {
                    let head = next.head();
                    let (_, newest) = newest.expect("a later root is kept");
                    holders.extend(below(newest, (head.basis.version(), head.system_time), witnessed));
                }
                None => { holders.insert(RootHolder::Newest); }
            }
        }
        Ok(holders)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::{Cut, TimedCut};

    fn at(head: &DbHead, position: u64, micros: i64) -> DbHead {
        head.advance(TimedCut { basis: Cut::new([3; 16], position), system_time: Timestamp(micros) }).unwrap()
    }

    /// A restore point holds the root below it, and not one a later kept root already serves.
    #[test]
    fn a_restore_window_holds_a_root_until_the_next_one_serves_its_start() {
        let genesis = DbHead::genesis([3; 16]);
        let window = i64::try_from(genesis.readable_window().as_micros()).unwrap();
        let next = (Version(9), Timestamp(1_000));
        let micros = u64::try_from(window).unwrap();
        assert_eq!(below(&at(&genesis, 20, 999 + window), next, Timestamp(0)), BTreeSet::from([RootHolder::RestoreWindow { micros }]));
        assert_eq!(below(&at(&genesis, 20, 1_000 + window), next, Timestamp(0)), BTreeSet::new());
    }
}
