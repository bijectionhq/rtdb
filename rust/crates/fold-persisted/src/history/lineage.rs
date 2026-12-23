//! Where a database stands in its fork family: the lineage that seals its keyrings, the fork that made it, its
//! ancestors and their caps, the loss it succeeds and the restores done in place.

use rtdb_history::basis::{RestoreLink, UndoneSpan};
use {rtdb_value::coord::Version, rtdb_catalog::publish::ForkEdge, rtdb_keys::names::LineageId};

use rtdb_history::lineage::fork_pins::ForkPins;

use rtdb_fold_core::ancestry::Ancestor;

use rtdb_catalog::ForkCap;
use crate::meta::Map;

use super::{Restore, restore::Asked};

#[derive(Clone, Debug)]
pub(crate) struct Lineage {
    /// The fork family whose lineage key seals this database's keyrings: its own id at genesis, its parent's in a fork.
    pub(crate) id: LineageId,
    pub(crate) edge: Option<ForkEdge>,
    /// The number of fork edges since the last materialized ancestor.
    pub(crate) depth: u32,
    /// The database this one succeeds as its declared loss: it serves only once that database's checked `End` names it
    /// as its lost successor. A successor of a fork child that never flushed reads the child's fork parent's root, and
    /// its birth lists the child ahead of that parent ([`DbHead::inheriting_losses`](crate::history::DbHead)). One of a
    /// regional replacement that never flushed reads its imported catalog and lists the replacement itself
    /// ([`DbHead::sharing_imported`](crate::history::DbHead)).
    pub(crate) succeeds_loss: Option<[u8; 16]>,
    /// The databases whose line this one inherits, nearest first: its fork ancestors and the lost databases between.
    pub(crate) ancestors: Vec<Ancestor>,
    /// The caps of the forks this database id descends from at a cut below their basis root, until every file they
    /// cap has been rewritten.
    pub(crate) caps: Vec<ForkCap>,
    /// Restore caps form a prefix. A birth cap can have exactly the same coordinates.
    pub(crate) restore_cap_count: usize,
    pub(crate) fork_pins: ForkPins,
    /// The newest in-place restores of this database id, oldest first, at most [`super::MAX_RESTORES`].
    pub(crate) restores: Vec<Restore>,
    /// Compact restore links outliving their feed records, oldest first.
    pub(crate) evicted_restore: Vec<EvictedRestore>,
    /// The name each kept restore's fork is bound to, by the fork.
    pub(crate) kept_names: Map<[u8; 16], String>,
    /// The undone intervals of the restores this database's inherited history passed through before its birth: those of
    /// the parent, source or lost database it continues. They judge inherited `rtdb$receipts` rows alone
    /// ([`Self::receipt_undone`]); every other inherited row the restores undid is hidden by its file's cap or was
    /// dropped when its file was rewritten. One for each restore done, however many receipts it undid.
    pub(crate) inherited_undone: Vec<UndoneSpan>,
    /// The newest restore of a database whose history this one continues, by the time of the birth, in that database's
    /// positions. A filtered fork keeps it although it keeps no [`Self::inherited_undone`]: a row that it lacks can be one
    /// that the restore undid, so its absence does not say that the row was never written.
    pub(crate) inherited_restore: Option<UndoneSpan>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EvictedRestore {
    pub(crate) link: RestoreLink,
    pub(crate) previous_marker: Option<u64>,
}

impl Lineage {
    pub(crate) fn genesis(database_id: [u8; 16]) -> Self {
        Self {
            id: LineageId(database_id), edge: None, depth: 0, succeeds_loss: None, ancestors: Vec::new(), caps: Vec::new(), restore_cap_count: 0,
            fork_pins: ForkPins::default(), restores: Vec::new(), evicted_restore: Vec::new(), kept_names: Map::new(),
            inherited_undone: Vec::new(), inherited_restore: None,
        }
    }

    /// The undone intervals a database born from this history inherits: all of them, whatever its cut, since the head's cut
    /// stays below the marker of a restore no transaction followed. Each marker lies at or below the root the birth opens,
    /// and the child's own line starts above that root, so none judges a receipt the child records. A nested interval is
    /// kept as well: it names the cap its own restore left.
    pub(crate) fn heritable_undone(&self) -> Vec<UndoneSpan> {
        self.restore_links().map(RestoreLink::span).chain(self.inherited_undone.iter().copied()).collect()
    }

    /// The restore that a database born from this history at `cut` reports as inherited: the newest of this database whose cap
    /// the cut reaches, else the one that this database inherited itself.
    pub(crate) fn heritable_restore(&self, cut: u64) -> Option<UndoneSpan> {
        self.newest(Asked::ReachedBy(cut)).map(RestoreLink::span).or(self.inherited_restore)
    }

    /// Whether a restore undid the `rtdb$receipts` row recorded at `position`. The row itself is the evidence that its key
    /// was used: no restore hides it ([`Self::file_cap`]), and a lookup answers an undone one as a redacted one
    /// (`spec/history.allium` `UndoneReceiptReadsAsRedacted`).
    pub(crate) fn receipt_undone(&self, position: u64) -> bool {
        self.was_restored(Asked::Undone(position))
    }

    /// Whether a restore, of this database or of the history it was born from, undid any version.
    pub(crate) fn undid_versions(&self) -> bool { self.was_restored(Asked::ANY) || self.inherited_restore.is_some() }

    /// The marker of the newest restore of this database or of the history it was born from.
    pub(crate) fn last_undo(&self) -> Option<u64> {
        self.restore_links().map(|link| link.span().marker).chain(self.inherited_restore.map(|span| span.marker)).max()
    }

    /// Whether a file whose rows lie between `first` and `through` can hold a version that a restore undid.
    pub(crate) fn may_hold_undone(&self, first: u64, through: u64) -> bool {
        let asked = Asked::Within { first, through };
        self.was_restored(asked) || self.inherited_restore.is_some_and(|span| asked.holds(span))
    }

    pub(crate) fn clear_caps(&mut self, at: u64) {
        self.restore_cap_count = self.caps.iter().take(self.restore_cap_count).filter(|cap| cap.at > at).count();
        self.caps.retain(|cap| cap.at > at);
    }

    pub(super) fn add_restore_cap(&mut self, cap: ForkCap) {
        self.caps.insert(self.restore_cap_count, cap);
        self.restore_cap_count += 1;
    }

    pub(super) fn birth_caps(&self) -> &[ForkCap] { self.caps.split_at(self.restore_cap_count).1 }

    pub(crate) fn materialize(&mut self, at: u64) {
        self.clear_caps(at);
        if self.caps.is_empty() && self.birth_edge().is_some_and(|edge| edge.frontier.0 <= at) {
            self.depth = 0;
        }
    }

    pub fn id(&self) -> LineageId { self.id }

    pub fn edge(&self) -> Option<ForkEdge> {
        self.birth_edge().filter(|_| self.depth != 0)
    }

    pub fn birth_edge(&self) -> Option<ForkEdge> { self.edge }

    /// How many forks deep this database is; a fork of it is one deeper.
    pub fn fork_depth(&self) -> u32 { self.depth }

    /// The database this one succeeds as a declared loss, if it is a loss successor.
    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.succeeds_loss }

    pub fn ancestors(&self) -> &[Ancestor] { &self.ancestors }

    pub fn fork_caps(&self) -> &[ForkCap] { &self.caps }

    /// The tightest `(system_time, position, valid_time)` cut of every fork or restore whose basis root holds this file.
    pub fn inherited_cap(&self, capped_at: Version) -> Option<ForkCap> { ForkCap::tightest(&self.caps, capped_at.0) }

    /// The cap of a file admitted at `capped_at`. Where its table `survives` a restore, only a birth limits what a child
    /// starts with, by its cut and never by its valid time ([`ForkCap::of_file`]).
    pub(crate) fn file_cap(&self, survives: bool, capped_at: Version) -> Option<ForkCap> {
        ForkCap::of_file(&self.caps, self.birth_caps(), survives, capped_at.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn inherited_cap_combines_tightest_system_time_and_valid_time_across_nested_caps() {
        let mut lineage = Lineage::genesis([1; 16]);
        lineage.caps.push(ForkCap { at: 5, position: 4, system_time: Timestamp(200), valid_time: Some(Timestamp(100)) });
        lineage.caps.push(ForkCap { at: 8, position: 3, system_time: Timestamp(150), valid_time: Some(Timestamp(300)) });

        let for_ancestor = lineage.inherited_cap(Version(4)).unwrap();
        assert_eq!(for_ancestor.system_time, Timestamp(150));
        assert_eq!(for_ancestor.position, 3);
        assert_eq!(for_ancestor.valid_time, Some(Timestamp(100)));

        let for_middle = lineage.inherited_cap(Version(6)).unwrap();
        assert_eq!(for_middle.system_time, Timestamp(150));
        assert_eq!(for_middle.valid_time, Some(Timestamp(300)));

        assert!(lineage.inherited_cap(Version(9)).is_none(), "child files above all caps are uncapped");
    }
}
