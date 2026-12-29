//! Where the log stands for this writer, and what it may serve from there.
//!
//! `verification/verus/writer_recovery` mounts this file, and its crate verifies it in place.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
use rtdb_tx::replay::Replayed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The next version and position after `head`, whose version is `current`, where `through` is already decided.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (head < u64::MAX && head + through < current + u64::MAX),
        out matches Some((decided, next)) ==> {
            &&& decided == if through > current { through } else { current }
            &&& next + current == head + decided + 1
            &&& head < next
        },
))]
pub(super) fn after(head: u64, current: u64, through: u64) -> Option<(u64, u64)> {
    let decided = through.max(current);
    let next = head.checked_add(decided - current)?.checked_add(1)?;
    Some((decided, next))
}

/// The end that the log answered while it named the generation of this writer's tenure. No other writer can append below it.
pub(crate) struct Tip {
    database: DatabaseId,
    epoch: WriterEpoch,
    head: u64,
}

/// A tip that holds everything that the writer acknowledged, and everything that a settled claim says is on the log.
pub(crate) struct Kept {
    tip: Tip,
    /// The position of the installed root that the database opened from. `None` where the writer recovers.
    opened: Option<u64>,
}

/// The right to serve: the state was replayed exactly to a tip of this writer's own.
pub(crate) struct Serving {
    tip: Tip,
    replayed: Replayed,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Tip {
        pub(crate) closed spec fn owner(self) -> DatabaseId { self.database }
        pub(crate) closed spec fn authority(self) -> u64 { self.epoch.0 }
        pub(crate) closed spec fn at(self) -> u64 { self.head }
    }

    impl Kept {
        pub(crate) closed spec fn won(self) -> Tip { self.tip }
        pub(crate) closed spec fn begun(self) -> Option<u64> { self.opened }
    }

    impl Serving {
        pub(crate) closed spec fn won(self) -> Tip { self.tip }
        pub(crate) closed spec fn replay(self) -> Replayed { self.replayed }

        #[verifier::type_invariant]
        closed spec fn reached(self) -> bool {
            &&& self.replayed.owner() == self.tip.owner()
            &&& self.replayed.end() == self.tip.at()
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tip {
    /// The caller read the tip after the log named this writer's generation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.owner() == database && out.authority() == epoch.0 && out.at() == head,
    ))]
    pub(in crate::pipeline) fn read(database: DatabaseId, epoch: WriterEpoch, head: u64) -> Self { Self { database, epoch, head } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(crate) fn head(&self) -> u64 { self.head }

    /// Keeps the tip of an opening from the root installed at `opened`. The log goes on from its root, so a tip below it says
    /// that the log lost records.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> opened <= self.at(),
            out matches Ok(kept) ==> kept.won() == self && kept.begun() == Some(opened),
            out matches Err(protected) ==> protected == opened,
    ))]
    pub(crate) fn opens(self, opened: u64) -> Result<Kept, u64> {
        if opened <= self.head { Ok(Kept { tip: self, opened: Some(opened) }) } else { Err(opened) }
    }

    /// Keeps the tip for a writer that acknowledged through `acknowledged` and whose claims landed through `landed`. An error
    /// names the position that the log no longer holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> acknowledged <= self.at() && (landed matches Some(last) ==> last <= self.at()),
            out matches Ok(kept) ==> kept.won() == self && kept.begun() is None,
            out matches Err(protected) ==> self.at() < protected
                && (protected == acknowledged || landed == Some(protected)),
    ))]
    pub(super) fn recovers(self, acknowledged: u64, landed: Option<u64>) -> Result<Kept, u64> {
        let protected = match landed {
            Some(last) if last > acknowledged => last,
            _ => acknowledged,
        };
        if protected <= self.head { Ok(Kept { tip: self, opened: None }) } else { Err(protected) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kept {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().at()))]
    pub(crate) fn head(&self) -> u64 { self.tip.head }

    /// The right to serve, only where `replayed` is this database's state exactly at the tip, over an image that is not newer
    /// than the root that the database opened from.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (replayed.end() == self.won().at() && replayed.owner() == self.won().owner()
                && (self.begun() matches Some(opened) ==> replayed.cut() <= opened)),
            out matches Some(serving) ==> serving.won() == self.won() && serving.replay() == replayed,
    ))]
    pub(crate) fn serving(self, replayed: Replayed) -> Option<Serving> {
        if !replayed.database().same(self.tip.database) || replayed.head() != self.tip.head { return None; }
        if let Some(opened) = self.opened {
            if replayed.image() > opened { return None; }
        }
        Some(Serving { tip: self.tip, replayed })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Serving {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().authority()))]
    pub(crate) fn epoch(&self) -> u64 { self.tip.epoch.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.tip.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.replay()))]
    pub(crate) fn replayed(&self) -> &Replayed { &self.replayed }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.won().at(), out == self.replay().end()))]
    pub(crate) fn head(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.tip.head
    }

    /// Whether the token was formed for the writer at `epoch` of `database`, whose prefix and acknowledged end both stand at
    /// the tip.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (database == self.won().owner() && epoch.0 == self.won().authority()
            && prefix_head == self.won().at() && acknowledged == self.won().at()),
    ))]
    pub(crate) fn starts(&self, database: DatabaseId, epoch: WriterEpoch, prefix_head: u64, acknowledged: u64) -> bool {
        self.database().same(database) && epoch.0 == self.epoch() && self.captures(prefix_head) && self.captures(acknowledged)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prefix_head == self.won().at())))]
    pub(crate) fn captures(&self, prefix_head: u64) -> bool { prefix_head == self.tip.head }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tip(head: u64) -> Tip { Tip::read(DatabaseId([1; 16]), WriterEpoch(4), head) }

    #[test]
    fn a_tip_is_kept_only_where_it_holds_every_acknowledged_and_settled_record() {
        assert!(tip(9).recovers(9, None).is_ok());
        assert!(tip(9).recovers(7, Some(9)).is_ok());
        assert_eq!(tip(9).recovers(10, Some(8)).err(), Some(10));
        assert_eq!(tip(9).recovers(7, Some(12)).err(), Some(12));
        assert!(tip(9).opens(9).is_ok());
        assert_eq!(tip(9).opens(10).err(), Some(10), "a log that lost the records under its root");
    }

    #[test]
    fn the_next_position_follows_both_the_log_and_the_decisions() {
        assert_eq!(after(5, 45, 44), Some((45, 6)));
        assert_eq!(after(5, 45, 47), Some((47, 8)));
        assert_eq!(after(u64::MAX, 1, 1), None);
    }
}
